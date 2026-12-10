"""Kiểm tra môi trường trước khi chạy (được start.bat gọi). Thoát mã 1 nếu thiếu thứ gì."""
import os
import re
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ok = True


JAVA_HINT = ("Cai Java 17+: tai ban Temurin 17 tai https://adoptium.net/temurin/releases/?version=17"
             + (" (hoac: brew install --cask temurin@17)" if sys.platform == "darwin" else "")
             + ", cai xong mo lai cua so roi chay lai.")


def fail(msg):
    global ok
    ok = False
    print("[THIEU] " + msg)


if sys.version_info < (3, 10):
    fail(f"Can Python 3.10+ (dang co {sys.version.split()[0]}). Tai: https://www.python.org/downloads/ (tick 'Add python.exe to PATH')")

if not shutil.which("java"):
    fail("Khong tim thay 'java'. " + JAVA_HINT)
else:
    out = subprocess.run(["java", "-version"], capture_output=True, text=True)
    m = re.search(r'version "(\d+)', out.stderr + out.stdout)
    if not m or int(m.group(1)) < 17:
        fail("Can Java 17+ (dang co: " + ((out.stderr or out.stdout).splitlines() or ["?"])[0] + "). " + JAVA_HINT)

exe = "p2p_transport.exe" if os.name == "nt" else "p2p_transport"
cands = [os.path.join(ROOT, "services", "cpp-transport", d, exe) for d in ("build", os.path.join("build", "Release"))]
plat = "windows" if os.name == "nt" else ("macos" if sys.platform == "darwin" else None)
if plat:
    cands.append(os.path.join(ROOT, "bin", plat, exe))
if not any(os.path.isfile(p) for p in cands):
    fail("Khong co " + exe + " (bin/" + str(plat) + "/ hoac ban build trong services/cpp-transport/build)")
jars = [os.path.join(ROOT, "services", "java-messaging", "target", "java-messaging.jar"), os.path.join(ROOT, "bin", "java-messaging.jar")]
if not any(os.path.isfile(p) for p in jars):
    fail("Khong co java-messaging.jar (bin\\ hoac services\\java-messaging\\target\\)")

if ok:
    print("[OK] Python " + sys.version.split()[0] + ", Java 17+, ban build san da co.")
sys.exit(0 if ok else 1)
