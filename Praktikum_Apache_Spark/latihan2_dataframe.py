import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, max, min, sum, desc
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType

# ================================================
# LATIHAN 2: DataFrame dan Spark SQL
# ================================================

spark = SparkSession.builder \
    .appName('Latihan2-DataFrame') \
    .master('local[*]') \
    .getOrCreate()

# ----- 1. Membuat DataFrame dari data manual -----
# Data mahasiswa: (NIM, Nama, Jurusan, IPK)
data_mahasiswa = [
    ('2021001', 'Andi Saputra', 'TI', 3.75),
    ('2021002', 'Budi Santoso', 'TI', 3.50),
    ('2021003', 'Citra Dewi', 'MI', 3.90),
    ('2021004', 'Dian Purnama', 'MI', 3.25),
    ('2021005', 'Eka Setiawan', 'TI', 3.60),
    ('2021006', 'Fitri Handayani', 'MI', 3.45),
    ('2021007', 'Gilang Ramadan', 'TI', 3.80),
    ('2021008', 'Hani Kusuma', 'MI', 3.15),
]

schema = StructType([
    StructField('NIM', StringType(), False),
    StructField('Nama', StringType(), False),
    StructField('Jurusan', StringType(), False),
    StructField('IPK', FloatType(), False),
])

df = spark.createDataFrame(data_mahasiswa, schema)

print('=== Schema DataFrame ===')
df.printSchema()

print('=== Seluruh Data ===')
df.show()

# ----- 2. Operasi Dasar DataFrame -----
print('=== Filter IPK >= 3.6 ===')
df.filter(col('IPK') >= 3.6).show()

print('=== Rata-rata IPK per Jurusan ===')
df.groupBy('Jurusan') \
    .agg(
        avg('IPK').alias('Rata_IPK'),
        count('NIM').alias('Jumlah')
    ) \
    .orderBy('Jurusan') \
    .show()

# ----- 3. Spark SQL -----
# Daftarkan DataFrame sebagai View (tabel virtual)
df.createOrReplaceTempView('mahasiswa')

print('=== Query SQL: Mahasiswa dengan IPK Tertinggi ===')
spark.sql('''
    SELECT Nama, Jurusan, IPK
    FROM mahasiswa
    ORDER BY IPK DESC
    LIMIT 3
''').show()

print('=== Query SQL: Statistik per Jurusan ===')
spark.sql('''
    SELECT
        Jurusan,
        COUNT(*) AS Jumlah_Mahasiswa,
        ROUND(AVG(IPK), 2) AS Rata_IPK,
        MAX(IPK) AS IPK_Tertinggi,
        MIN(IPK) AS IPK_Terendah
    FROM mahasiswa
    GROUP BY Jurusan
    ORDER BY Rata_IPK DESC
''').show()

spark.stop()
