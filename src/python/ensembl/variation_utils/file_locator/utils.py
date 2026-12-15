import os
import shutil
import subprocess
import tempfile


def download_file(url: str, target_file: str) -> bool:
    """Publish only complete downloads, preserving any earlier good copy."""
    with tempfile.TemporaryDirectory(
        dir=os.path.dirname(os.path.abspath(target_file))
    ) as dest:
        partial = os.path.join(dest, "download")
        result = subprocess.run(
            ["wget", "--tries=3", "--timeout=30", "-O", partial, "--", url]
        )
        if result.returncode:
            return False
        os.replace(partial, target_file)
    return True


def copy_file(source_file, target_file) -> bool:
    try:
        shutil.copy(source_file, target_file)
        return True
    except Exception as e:
        print(
            f"[WARNING] Copy failed - {e}\n"
            + f"\tsource file - {source_file}\n"
            + f"\ttarget directory - {target_file}"
        )
        return False
