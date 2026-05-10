import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, round, rank
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName('Latihan3-CSV') \
    .master('local[*]') \
    .getOrCreate()

# Membaca file CSV
df = spark.read.csv(
    'nilai_mahasiswa.csv',
    header=True,
    inferSchema=True
)

print('=== Data Awal ===')
df.show()
print('Jumlah baris:', df.count())

# Rata-rata nilai per mahasiswa
print('=== Rata-rata Nilai per Mahasiswa ===')
df.groupBy('NIM', 'Nama') \
    .agg(round(avg('Nilai'), 2).alias('Rata_Nilai')) \
    .orderBy('Rata_Nilai', ascending=False) \
    .show()

# Nilai tertinggi dan terendah per mata kuliah
print('=== Statistik per Mata Kuliah ===')
df.createOrReplaceTempView('nilai')

spark.sql('''
    SELECT 
        MataKuliah,
        ROUND(AVG(Nilai), 2) as Rata_Nilai,
        MAX(Nilai) as Nilai_Max,
        MIN(Nilai) as Nilai_Min
    FROM nilai
    GROUP BY MataKuliah
    ORDER BY Rata_Nilai DESC
''').show()

spark.stop()