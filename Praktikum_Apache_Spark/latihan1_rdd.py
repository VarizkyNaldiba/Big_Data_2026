import findspark
findspark.init()

from pyspark.sql import SparkSession
# ================================================
# LATIHAN 1: RDD - Resilient Distributed Dataset
# ================================================
# Membuat SparkSession
spark = SparkSession.builder \
    .appName('Latihan1-RDD') \
    .master('local[*]') \
    .getOrCreate()
# Akses SparkContext dari SparkSession
sc = spark.sparkContext
# ----- 1. Membuat RDD dari list -----
data = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
rdd = sc.parallelize(data)
print('Jumlah partisi:', rdd.getNumPartitions())
print('Semua data:', rdd.collect())

# ----- 2. Transformasi RDD -----
# map: kalikan setiap elemen dengan 2
rdd_double = rdd.map(lambda x: x * 2)
print('Dikalikan 2:', rdd_double.collect())
# filter: ambil hanya bilangan genap
rdd_even = rdd.filter(lambda x: x % 2 == 0)
print('Bilangan genap:', rdd_even.collect())

# ----- 3. Action pada RDD -----
print('Jumlah elemen:', rdd.count())
print('Total (sum):', rdd.sum())

print('Rata-rata (mean):', rdd.mean())
print('Nilai terbesar:', rdd.max())
print('Nilai terkecil:', rdd.min())

# ----- 4. RDD dari teks -----
words = [
    'apache', 'spark', 'hadoop', 'big', 'data',
    'spark', 'apache', 'big', 'spark'
]
words_rdd = sc.parallelize(words)
# Word Count sederhana
word_count = words_rdd \
    .map(lambda w: (w, 1)) \
    .reduceByKey(lambda a, b: a + b)
print('Word Count:')
for word, count in sorted(word_count.collect()):
    print(f' {word}: {count}')
spark.stop()
print('Selesai!')