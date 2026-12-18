import csv, html, re, itertools, hashlib
from pathlib import Path
import xml.etree.ElementTree as ET
from pyspark.sql import SparkSession, functions as F
from skills import PATTERNS

assert hashlib.sha256(Path("input.csv").read_bytes()).hexdigest() == "746c765d67727ebcd3eb02dcbf69a426ad1d1f413c1640a289952a8f3a84d077"
Path("lake").mkdir()
spark = (SparkSession.builder.appName("Python vacancies")
    .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake","org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type","jdbc")
    .config("spark.sql.catalog.lake.uri","jdbc:sqlite:/work/lake/catalog.db")
    .config("spark.sql.catalog.lake.jdbc.schema-version","V1")
    .config("spark.sql.catalog.lake.warehouse","file:///work/lake/warehouse")
    .config("spark.sql.shuffle.partitions","4").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
sql = spark.sql
sql("CREATE NAMESPACE lake.db")
raw = spark.read.csv("input.csv",header=True,multiLine=True,escape='"')
assert len(raw.columns)==17 and all(t=="string" for _,t in raw.dtypes)
raw.writeTo("lake.db.bronze").using("iceberg").tableProperty("write.format.default","parquet").create()
sql("SELECT file_format,sum(record_count) FROM lake.db.bronze.files GROUP BY 1").show()

@F.udf("array<string>")
def extract(*fields):
    content = " ".join(html.unescape(re.sub(r"<[^>]+>", "", x or "")) for x in fields)
    return sorted(k for k,p in PATTERNS.items() if p.search(content))

root=ET.parse("rates.xml").getroot()
rates={v.findtext("CharCode"):float(v.findtext("Value").replace(",","."))/int(v.findtext("Nominal")) for v in root}
print("FX",root.get("Date"),rates["USD"],rates["EUR"])
d=sql("""SELECT *, cast(id AS bigint) vid, to_date(published_at) published,
  double(salary_from) lo, double(salary_to) hi
  FROM lake.db.bronze WHERE query IN ('Python developer','Python разработчик')
  AND lower(name) RLIKE 'python|питон'""")
c=F.col
rate=F.when(c("currency").isin("RUR","RUB"),1.).when(c("currency")=="USD",rates["USD"]).when(c("currency")=="EUR",rates["EUR"])
d=(d.withColumn("skills",extract("name","requirement","responsibility"))
   .withColumn("amount",F.coalesce((c("lo")+c("hi"))/2,c("lo"),c("hi")))
   .withColumn("gross",c("amount")*rate).cache())
# Без идентификатора и названия нельзя однозначно определить вакансию.
# Ошибка даты или будущая дата искажает месячные партиции.
# Пустой список теряет вакансию, дубли навыков завышают частоты.
# Нечисловые границы и перевёрнутые вилки дают неверную среднюю.
# Неизвестная валюта не допускает корректного пересчёта.
checks={"required":"vid is null or trim(name)='' or name is null",
        "date":"published is null or published>current_date()",
        "skills":"size(skills)<1 or size(array_distinct(skills))<>size(skills)",
        "bounds":"(salary_from is not null and lo is null) or (salary_to is not null and hi is null) or lo>hi",
        "fx":"amount is not null and gross is null"}
stats=d.agg(*[F.sum(F.expr(f"if({expr},1,0)")).alias(k) for k,expr in checks.items()]).first()
print("checks",stats)
assert not any(stats)
# Повтор id удвоил бы вклад одной вакансии.
assert d.count()==d.select("vid").distinct().count()==488
# Вне диапазона возможна ошибка единицы оплаты. Исключаем только сумму.
valid=c("gross").between(10000,2000000)
a=c("gross")*12
tax=a*.13+sum(F.greatest(a-limit,F.lit(0))*step for limit,step in
             [(2400000,.02),(5000000,.03),(20000000,.02),(50000000,.02)])
silver=d.select("vid","published","skills","currency","lo","hi",
    F.when(c("currency").isin("RUB","RUR"),c("amount")).alias("hw3_rub"),
    F.when(valid,F.round((a-tax)/12,2).cast("decimal(14,2)")).alias("net"))
silver.writeTo("lake.db.silver").using("iceberg").partitionedBy(F.months("published")).create()
d.unpersist()
sql("SELECT partition,record_count FROM lake.db.silver.partitions").show()
sql("SELECT currency,count(*),count(net),count(hw3_rub) FROM lake.db.silver GROUP BY 1").show()

@F.udf("array<string>")
def stacks(skills):
    return [" + ".join(t) for n in (1,2,3) for t in itertools.combinations(skills,n)]

spark.table("lake.db.silver").select("net","hw3_rub",F.explode(stacks("skills")).alias("stack")).createOrReplaceTempView("expanded")
sql("""SELECT stack, size(split(stack,' [+] ')) AS n, count(*) AS jobs,
 count(net) AS paid, median(net) AS m, count(hw3_rub) AS old_paid, median(hw3_rub) AS old_m
 FROM expanded GROUP BY stack""").cache().createOrReplaceTempView("agg")
def query(limit):
    return f"SELECT n,stack,jobs,paid,CASE WHEN paid>={limit} THEN m END AS med FROM agg"
sql("CREATE TABLE lake.db.gold USING iceberg AS "+query(30))
def rows(name):
    with open("reference/"+name+".csv",encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))
orig={r.stack:r for r in sql("SELECT * FROM agg").collect()}
ref=rows("salary")
for r in ref:
    x=orig[r["stack"]]
    assert (x.old_paid,x.old_m)==(int(r["stack_n"]),float(r["stack_median"])),r
print("HW3 salary matches",len(ref))
def read(suffix=""):
    return {r.stack:r for r in sql("SELECT * FROM lake.db.gold "+suffix).collect()}
first=read()
order=lambda k:(-first[k].jobs,k.split(" + "))
top=[]
for n in (1,2,3):
    expected={" + ".join(filter(None,[r["first"],r["second"],r["third"]])):int(r["frequency"]) for r in rows(f"skills-{n}")}
    actual={k:r.jobs for k,r in first.items() if r.n==n}
    assert actual==expected
    keys=sorted(actual,key=order)[:10]
    assert keys==sorted(expected,key=lambda k:(-expected[k],k.split(" + ")))[:10]
    top+=keys
    print("HW3 match",n,len(actual),sum(actual.values()))
sql("ALTER TABLE lake.db.gold CREATE TAG hw3")
sql("INSERT OVERWRITE lake.db.gold "+query(10))
sql("SELECT committed_at,snapshot_id,parent_id,operation FROM lake.db.gold.snapshots ORDER BY committed_at").show(truncate=False)
sql("SELECT name,type,snapshot_id FROM lake.db.gold.refs").show(truncate=False)
old=read("VERSION AS OF 'hw3'")
new=read()
assert old==first and old.keys()==new.keys()
for k,x in old.items():
    y=new[k]
    assert x[:4]==y[:4] and (x.med is None)==(x.paid<30) and (y.med is None)==(y.paid<10)
    assert x.med is None or x.med==y.med
for version in (old,new):
    print("medians", [sum(r.med is not None and r.n==n for r in version.values()) for n in (1,2,3)])
with open("results.csv","w",encoding="utf8",newline="") as f:
    w=csv.writer(f)
    w.writerow(["n","stack","jobs","paid","median30","median10","rub_count_hw3","rub_median_hw3","top10"])
    for k in sorted(new,key=lambda k:(new[k].n,order(k))):
        w.writerow([*old[k],new[k].med,orig[k].old_paid,orig[k].old_m,k in top])
spark.stop()
print("SUCCESS")
