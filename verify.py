import tempfile, zipfile, csv
from pathlib import Path
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO

# Spark записывает абсолютные URI контейнера, в том числе в Avro-манифесты.
class ArchiveIO(PyArrowFileIO):
    @staticmethod
    def parse_location(location, properties=None):
        from urllib.parse import urlparse
        path = urlparse(location).path
        if path.startswith("/work/lake/"):
            return "file", "", (root/path.removeprefix("/work/")).as_posix()
        return PyArrowFileIO.parse_location(location, properties or {})

with tempfile.TemporaryDirectory() as temp:
    root=Path(temp)
    with zipfile.ZipFile("lake.zip") as z:
        z.extractall(root)
    db=(root/"lake/catalog.db").as_posix()
    catalog=SqlCatalog("lake",uri="sqlite:///"+db,**{"py-io-impl":"__main__.ArchiveIO"})
    silver=catalog.load_table("db.silver")
    assert silver.scan().to_arrow().num_rows==488
    print("Silver",silver.spec())
    gold=catalog.load_table("db.gold")
    with open("results.csv",encoding="utf-8-sig") as f:
        rows={r["stack"]:r for r in csv.DictReader(f)}
    for name,col in [("hw3","median30"),("main","median10")]:
        sid=gold.refs()[name].snapshot_id
        data=gold.scan(snapshot_id=sid).to_arrow().to_pylist()
        assert len(data)==len(rows)==len(set(x["stack"] for x in data))
        for x in data:
            r=rows[x["stack"]]
            assert all(x[key]==int(r[key]) for key in ("n","jobs","paid"))
            assert x["med"]==(float(r[col]) if r[col] else None)
        print(name,sid,len(data),sum(x["med"] is not None for x in data),"OK")
    catalog.engine.dispose()

