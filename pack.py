from pathlib import Path
import tempfile, sqlite3, zipfile
with tempfile.TemporaryDirectory() as tmp, zipfile.ZipFile("lake.zip","w",zipfile.ZIP_DEFLATED) as z:
    db=Path(tmp)/"catalog.db"
    src=sqlite3.connect("lake/catalog.db")
    dst=sqlite3.connect(db)
    src.backup(dst)
    src.close()
    dst.execute("DELETE FROM iceberg_tables WHERE table_name='bronze'")
    dst.commit()
    dst.close()
    z.write(db,"lake/catalog.db")
    for name in ("silver","gold"):
        for p in Path("lake/warehouse/db",name).rglob("*"):
            if p.is_file() and not p.name.startswith("."):
                z.write(p,p.as_posix())
