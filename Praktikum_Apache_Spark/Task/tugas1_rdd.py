from pyspark.sql import SparkSession
import findspark
findspark.init()

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Tugas 1 RDD Data Penjualan") \
    .getOrCreate()

sc = spark.sparkContext

# Membaca data dari file CSV
rdd_raw = sc.textFile("data_penjualan.csv")

# Menyaring header dan mem-parsing data CSV (Produk, Kategori, Harga, Jumlah_Terjual)
header = rdd_raw.first()
rdd = rdd_raw.filter(lambda baris: baris != header) \
             .map(lambda baris: baris.split(",")) \
             .map(lambda kolom: (kolom[0], kolom[1], int(kolom[2]), int(kolom[3])))
print("\n" + "="*50)
print("67. Hitung total pendapatan (Harga x Jumlah_Terjual) untuk setiap produk")
print("="*50)
# Map: (Produk, Harga * Jumlah_Terjual)
pendapatan_per_produk = rdd.map(lambda x: (x[0], x[2] * x[3]))
for produk, pendapatan in pendapatan_per_produk.collect():
    print(f"Produk: {produk}, Total Pendapatan: Rp{pendapatan:,}")
print("\n" + "="*50)
print("68. Hitung total pendapatan per kategori")
print("="*50)
# Map: (Kategori, Harga * Jumlah_Terjual) lalu ReduceByKey
pendapatan_per_kategori = rdd.map(lambda x: (x[1], x[2] * x[3])).reduceByKey(lambda a, b: a + b)
for kategori, pendapatan in pendapatan_per_kategori.collect():
    print(f"Kategori: {kategori}, Total Pendapatan: Rp{pendapatan:,}")
print("\n" + "="*50)
print("69. Tampilkan produk dengan pendapatan tertinggi")
print("="*50)
# max() menggunakan elemen kedua dari tuple (pendapatan) sebagai key
produk_tertinggi = pendapatan_per_produk.max(key=lambda x: x[1])
print(f"Produk Pendapatan Tertinggi: {produk_tertinggi[0]} dengan Rp{produk_tertinggi[1]:,}")
print("\n" + "="*50)
print("70. Hitung rata-rata harga produk per kategori")
print("="*50)
# Map: (Kategori, (Harga, 1)), ReduceByKey: menjumlahkan total harga & total item, MapValues: rata-rata
rata_rata_harga_kategori = rdd.map(lambda x: (x[1], (x[2], 1))) \
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])) \
    .mapValues(lambda v: v[0] / v[1])
for kategori, rata_rata in rata_rata_harga_kategori.collect():
    print(f"Kategori: {kategori}, Rata-rata Harga: Rp{rata_rata:,.2f}")
# Menghentikan SparkSession
spark.stop()