"""Read single-file provider archives without extracting paths to disk."""
from io import BytesIO, TextIOWrapper
from zipfile import ZipFile
from .provider import SourceError

def lines(content):
  with ZipFile(BytesIO(content)) as archive:
    files = archive.infolist()
    if len(files) != 1 or files[0].file_size > 256 * 1024**2:
      raise SourceError('Unexpected bulk archive size or layout')
    with archive.open(files[0]) as stream:
      yield from TextIOWrapper(stream, encoding='utf-8-sig', newline='')
