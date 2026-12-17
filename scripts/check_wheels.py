"""Check a directory of built mmapq wheels for one architecture.

    python3 -I scripts/check_wheels.py <wheel dir> <x86_64|aarch64> <repo dir>
    python3 -I scripts/check_wheels.py --self-test

Fails closed: exit 0 only if the directory holds exactly one wheel per
supported CPython (3.10-3.15) for the architecture, nothing else, and every
wheel
  - is named mmapq-<version>-cp3N-cp3N-<platform>.whl, where <version> is
    src/mmapq/_version.py and <platform> includes manylinux_2_28_<arch> with
    no manylinux tag newer than 2_28 and no legacy alias (manylinux2014 etc.;
    pyproject.toml's repair command tags 2_28 only);
  - has a WHEEL file that is not purelib and whose Tag lines match the name;
  - contains the package, both extension modules built for its CPython and
    architecture, _version.py, admin.py and the LICENSE, and nothing outside
    mmapq/ and its dist-info (no vendored libraries);
  - declares the mmapq-ids console script (entry_points.txt);
  - has METADATA with the same version, Requires-Python >=3.10 and
    Requires-Dist cffi>=1.17.1.
Prints one line per wheel and a final "check_wheels: OK" or FAIL lines.
"""
import os
import configparser
import re
import sys
import tempfile
import zipfile

PYTHONS = ["310", "311", "312", "313", "314", "315"]
ARCHS = ("x86_64", "aarch64")
REQUIRES_PYTHON = ">=3.10"
REQUIRES_CFFI = "cffi>=1.17.1"


def repo_version(repo):
    text = open(os.path.join(repo, "src", "mmapq", "_version.py")).read()
    m = re.search(r'__version__ = "([^"]+)"', text)
    if not m:
        raise SystemExit("check_wheels: FAIL cannot read __version__ from _version.py")
    return m.group(1)


def check(wheel_dir, arch, version):
    """Return a list of failure strings (empty = all good)."""
    fails = []
    if arch not in ARCHS:
        return [f"unknown arch {arch}"]
    names = sorted(os.listdir(wheel_dir))
    seen = {}
    for n in names:
        if not n.endswith(".whl"):
            fails.append(f"not a wheel: {n}")
            continue
        parts = n[:-4].split("-")
        if len(parts) != 5:
            fails.append(f"unexpected wheel name: {n}")
            continue
        dist, ver, py, abi, plat = parts
        if dist != "mmapq":
            fails.append(f"{n}: distribution {dist}, expected mmapq")
        if ver != version:
            fails.append(f"{n}: version {ver}, expected {version}")
        if not py.startswith("cp3") or py[2:] not in PYTHONS or abi != py:
            fails.append(f"{n}: tag {py}-{abi} is not a supported CPython")
            continue
        if py[2:] in seen:
            fails.append(f"{n}: second wheel for {py} (also {seen[py[2:]]})")
        seen[py[2:]] = n
        plats = plat.split(".")
        if f"manylinux_2_28_{arch}" not in plats:
            fails.append(f"{n}: platform {plat} lacks manylinux_2_28_{arch}")
        for p in plats:
            m = re.fullmatch(r"manylinux_2_(\d+)_(\w+)", p)
            if not m:
                fails.append(f"{n}: platform tag {p} is not manylinux_2_N")
            elif int(m.group(1)) > 28 or m.group(2) != arch:
                fails.append(f"{n}: platform tag {p} newer than 2_28 or wrong arch")
        fails += check_contents(os.path.join(wheel_dir, n), n, py, arch, version, plats)
    for p in PYTHONS:
        if p not in seen:
            fails.append(f"missing the cp{p} wheel")
    return fails


def check_contents(path, n, py, arch, version, plats):
    fails = []
    try:
        z = zipfile.ZipFile(path)
    except zipfile.BadZipFile:
        return [f"{n}: not a zip file"]
    files = set(z.namelist())
    di = f"mmapq-{version}.dist-info/"
    suffix = f".cpython-{py[2:]}-{arch}-linux-gnu.so"
    need = ["mmapq/__init__.py", "mmapq/_version.py", "mmapq/admin.py",
            f"mmapq/_cffi{suffix}", f"mmapq/_borrowed_buffer{suffix}",
            di + "METADATA", di + "WHEEL", di + "RECORD", di + "licenses/LICENSE",
            di + "entry_points.txt"]
    for f in need:
        if f not in files:
            fails.append(f"{n}: missing {f}")
    for f in sorted(files):
        if not (f.startswith("mmapq/") or f.startswith(di)):
            fails.append(f"{n}: unexpected file {f}")
    if di + "WHEEL" in files:
        wheel = z.read(di + "WHEEL").decode()
        if "Root-Is-Purelib: false" not in wheel:
            fails.append(f"{n}: WHEEL is not Root-Is-Purelib: false")
        tags = sorted(l.split(": ", 1)[1] for l in wheel.splitlines() if l.startswith("Tag: "))
        want = sorted(f"{py}-{py}-{p}" for p in plats)
        if tags != want:
            fails.append(f"{n}: WHEEL tags {tags} != name tags {want}")
    if di + "entry_points.txt" in files:
        eps = configparser.ConfigParser(interpolation=None)
        eps.optionxform = str
        try:
            eps.read_string(z.read(di + "entry_points.txt").decode())
            eps.defaults().clear()
            valid = eps.get("console_scripts", "mmapq-ids", fallback=None) == "mmapq.admin:main"
        except (configparser.Error, UnicodeError):
            valid = False
        if not valid:
            fails.append(f"{n}: entry_points.txt does not declare mmapq-ids = mmapq.admin:main")
    if di + "METADATA" in files:
        meta = z.read(di + "METADATA").decode()
        hdr = meta.split("\n\n", 1)[0].splitlines()
        if f"Version: {version}" not in hdr:
            fails.append(f"{n}: METADATA Version is not {version}")
        if f"Requires-Python: {REQUIRES_PYTHON}" not in hdr:
            fails.append(f"{n}: METADATA lacks Requires-Python: {REQUIRES_PYTHON}")
        if f"Requires-Dist: {REQUIRES_CFFI}" not in hdr:
            fails.append(f"{n}: METADATA lacks Requires-Dist: {REQUIRES_CFFI}")
    return fails


def make_wheel(d, version, py, arch, plat=None, drop=(), extra=(), meta_version=None, group="console_scripts"):
    """Write a synthetic wheel for the self-test."""
    plat = plat or f"manylinux_2_27_{arch}.manylinux_2_28_{arch}"
    n = f"mmapq-{version}-cp{py}-cp{py}-{plat}.whl"
    di = f"mmapq-{version}.dist-info/"
    suffix = f".cpython-{py}-{arch}-linux-gnu.so"
    tags = "".join(f"Tag: cp{py}-cp{py}-{p}\n" for p in plat.split("."))
    files = {
        "mmapq/__init__.py": "", "mmapq/_version.py": "", "mmapq/admin.py": "",
        f"mmapq/_cffi{suffix}": "", f"mmapq/_borrowed_buffer{suffix}": "",
        di + "entry_points.txt": f"[{group}]\nmmapq-ids = mmapq.admin:main\n",
        di + "METADATA": f"Metadata-Version: 2.4\nName: mmapq\nVersion: {meta_version or version}\n"
                         f"Requires-Python: {REQUIRES_PYTHON}\nRequires-Dist: {REQUIRES_CFFI}\n\nbody\n",
        di + "WHEEL": f"Wheel-Version: 1.0\nRoot-Is-Purelib: false\n{tags}",
        di + "RECORD": "", di + "licenses/LICENSE": "",
    }
    for f in drop:
        files.pop(f.format(di=di, suffix=suffix), None)
    for f in extra:
        files[f] = ""
    with zipfile.ZipFile(os.path.join(d, n), "w") as z:
        for k, v in files.items():
            z.writestr(k, v)
    return n


def self_test():
    v, a = "9.9.9", "x86_64"
    cases = [
        ("good set", {}, True),
        ("missing cp315", {"skip": "315"}, False),
        ("extra file", {"stray": True}, False),
        ("wrong version in name", {"bad_name_version": "310"}, False),
        ("wrong METADATA version", {"meta_version": "311"}, False),
        ("missing _cffi .so", {"drop": ("312", "mmapq/_cffi{suffix}")}, False),
        ("wrong entry point group", {"wrong_group": "311"}, False),
        ("missing mmapq-ids entry point", {"drop": ("311", "{di}entry_points.txt")}, False),
        ("missing admin.py", {"drop": ("315", "mmapq/admin.py")}, False),
        ("tag newer than 2_28", {"plat": ("313", f"manylinux_2_34_{a}")}, False),
        ("legacy alias tag (manylinux2014)",
         {"plat": ("313", f"manylinux2014_{a}.manylinux_2_17_{a}.manylinux_2_28_{a}")}, False),
        ("no manylinux_2_28 tag", {"plat": ("313", f"manylinux_2_17_{a}")}, False),
        ("vendored library", {"extra": ("314", "mmapq.libs/libx.so")}, False),
        ("second wheel for one Python", {"dup": "310"}, False),
        ("wrong arch", {"arch_arg": "aarch64"}, False),
    ]
    ok = 0
    for name, o, expect in cases:
        with tempfile.TemporaryDirectory() as d:
            for py in PYTHONS:
                if o.get("skip") == py:
                    continue
                kw = {}
                if o.get("drop", (None,))[0] == py:
                    kw["drop"] = o["drop"][1:]
                if o.get("plat", (None,))[0] == py:
                    kw["plat"] = o["plat"][1]
                if o.get("extra", (None,))[0] == py:
                    kw["extra"] = o["extra"][1:]
                if o.get("meta_version") == py:
                    kw["meta_version"] = "0.0.0"
                if o.get("wrong_group") == py:
                    kw["group"] = "other_group"
                ver = "0.0.1" if o.get("bad_name_version") == py else v
                make_wheel(d, ver, py, a, **kw)
            if o.get("dup"):
                make_wheel(d, v, o["dup"], a, plat=f"manylinux_2_28_{a}")
            if o.get("stray"):
                open(os.path.join(d, "stray.txt"), "w").close()
            fails = check(d, o.get("arch_arg", a), v)
        passed = not fails
        good = passed == expect
        ok += good
        print(f"  {'ok  ' if good else 'BAD '} {name}: {'pass' if passed else 'fail'} "
              f"(expected {'pass' if expect else 'fail'})")
    print(f"self-test: {ok}/{len(cases)} cases as expected")
    return ok == len(cases)


def main(argv):
    if argv == ["--self-test"]:
        return 0 if self_test() else 1
    if len(argv) != 3:
        print(__doc__.split("\n\n")[0].strip() + "\n(see the module docstring)", file=sys.stderr)
        return 2
    wheel_dir, arch, repo = argv
    version = repo_version(repo)
    fails = check(wheel_dir, arch, version)
    for n in sorted(os.listdir(wheel_dir)):
        print(f"  {n}")
    if fails:
        for f in fails:
            print(f"check_wheels: FAIL {f}")
        return 1
    print(f"check_wheels: OK {len(PYTHONS)} wheels, mmapq {version}, manylinux_2_28 {arch}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
