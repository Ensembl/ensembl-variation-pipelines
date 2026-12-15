import shutil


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
