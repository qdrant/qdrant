import io
import tarfile


def edit_snapshot_file(snapshot: bytes, file_name: str, edit) -> bytes:
    # The snapshot with one top-level file passed through `edit` (None if absent)
    content = None
    out = io.BytesIO()
    with tarfile.open(fileobj=io.BytesIO(snapshot)) as src, tarfile.open(fileobj=out, mode='w') as dst:
        for info in src.getmembers():
            data = src.extractfile(info).read() if info.isfile() else None
            if info.name.removeprefix('./') == file_name:
                content = data
                continue
            if data is not None:
                # Python can't write sparse entries back, store them as regular files
                info.type = tarfile.REGTYPE
                info.size = len(data)
                data = io.BytesIO(data)
            dst.addfile(info, data)
        content = edit(content)
        info = tarfile.TarInfo(name=file_name)
        info.size = len(content)
        dst.addfile(info, io.BytesIO(content))
    return out.getvalue()


def rewrite_snapshot(snapshot: bytes, drop=lambda name: False, edit=lambda name, data: data, add_dirs=()) -> bytes:
    # The snapshot without the entries `drop` selects, each file passed through `edit`, and with
    # an extra empty directory at each of `add_dirs`
    out = io.BytesIO()
    with tarfile.open(fileobj=io.BytesIO(snapshot)) as src, tarfile.open(fileobj=out, mode='w') as dst:
        for info in src.getmembers():
            name = info.name.removeprefix('./')
            if drop(name):
                continue
            if not info.isfile():
                dst.addfile(info)
                continue
            data = edit(name, src.extractfile(info).read())
            # Python can't write sparse entries back, store them as regular files
            info.type = tarfile.REGTYPE
            info.size = len(data)
            dst.addfile(info, io.BytesIO(data))
        for name in add_dirs:
            info = tarfile.TarInfo(name=name)
            info.type = tarfile.DIRTYPE
            info.mode = 0o755
            dst.addfile(info)
    return out.getvalue()
