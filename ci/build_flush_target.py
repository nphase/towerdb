# SPDX-License-Identifier: BUSL-1.1
"""Build a separate Linux AIO comparison binary in the isolated allocator container."""
from pathlib import Path
import shutil
import subprocess
import sys


def change(text, old, new):
    if text.count(old) != 1:
        raise ValueError(f"unexpected SPDK 25.05 source near {old!r}")
    return text.replace(old, new)


def instrument(text):
    task = "struct bdev_aio_task {"
    text = change(text, task, task + "\n\tstruct tower_sample *tower;")
    linux = "#else\nstatic int\nbdev_aio_submit_io("
    text = change(text, linux, '#else\n#include "/src/ci/flush_aio.h"\nstatic int\nbdev_aio_submit_io(')
    text = change(text, "return io_submit(aio_ch->io_ctx, 1, &iocb);",
                  "return tower_issue(aio_task, aio_ch->io_ctx, iocb, "
                  "type == SPDK_BDEV_IO_TYPE_READ ? 'R' : 'W');")
    match = "if (events[i].res == aio_task->len)"
    text = change(text, match, "tower_complete(aio_task, &events[i]);\n\t\t" + match)
    start = text.index("static void\nbdev_aio_flush(")
    end = text.index("\n}\n", start) + 3
    text = text[:start] + text[end:]
    return change(text, "bdev_aio_flush((struct file_disk *)bdev_io->bdev->ctxt,",
                  "tower_barrier(ch, (struct file_disk *)bdev_io->bdev->ctxt,")


if __name__ == "__main__":
    root = Path("/opt/spdk")
    out = Path(sys.argv[1]).resolve()
    if (not Path("/.dockerenv").exists() or sys.platform != "linux" or
            not out.is_relative_to("/out") or not out.is_dir()):
        sys.exit("expected the disposable Linux allocator image and an /out subdirectory")
    module = root/"module/bdev/aio"
    app = root/"app/nvmf_tgt"
    src = module/"bdev_aio.c"
    original = src.read_text()
    try:
        src.write_text(instrument(original))
        subprocess.run(["make", "-j2"], cwd=module, check=True)
        subprocess.run(["make", "-j2", "APP=tower_flush"], cwd=app, check=True)
        shutil.copy2(app/"tower_flush", out/"tower_flush")
    finally:
        src.write_text(original)
        subprocess.run(["make", "-j2"], cwd=module, check=True)
