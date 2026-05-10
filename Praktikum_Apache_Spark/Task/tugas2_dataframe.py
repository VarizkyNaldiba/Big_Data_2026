import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, avg, count, max, min, sum, round, rank
from pyspark.sql.window import Window

# Inisialisasi SparkSession
spark = SparkSession.builder \
    .appName("Tugas 2 DataFrame") \
    .getOrCreate()

# Membaca data dari file CSV yang berada di parent directory
df = spark.read.csv(
    '../nilai_mahasiswa.csv',
    header=True,
    inferSchema=True
)

print("\n=== Data Awal ===")
df.show()

print("\n" + "="*70)
print("71. Tampilkan daftar mahasiswa yang lulus (nilai >= 70) untuk setiap mata kuliah")
print("="*70)
# Menggunakan filter untuk mencari nilai >= 70
df_lulus = df.filter(col("Nilai") >= 70).select("MataKuliah", "NIM", "Nama", "Nilai")
# Diurutkan berdasarkan MataKuliah dan Nilai (Tertinggi ke Terendah)
df_lulus.orderBy("MataKuliah", col("Nilai").desc()).show()


print("\n" + "="*70)
print("72. Hitung persentase kelulusan per mata kuliah")
print("="*70)
# Membuat kolom penanda Lulus (1) dan Tidak Lulus (0)
df_lulus_flag = df.withColumn("Lulus", when(col("Nilai") >= 70, 1).otherwise(0))
# Melakukan grouping berdasarkan MataKuliah untuk menghitung total dan persentase
df_persentase = df_lulus_flag.groupBy("MataKuliah") \
    .agg(
        count("NIM").alias("Total_Mahasiswa"),
        sum("Lulus").alias("Jumlah_Lulus")
    ) \
    .withColumn("Persentase_Lulus (%)", round((col("Jumlah_Lulus") / col("Total_Mahasiswa")) * 100, 2))

df_persentase.select("MataKuliah", "Total_Mahasiswa", "Jumlah_Lulus", "Persentase_Lulus (%)").show()


print("\n" + "="*70)
print("73. Laporan ringkasan per mata kuliah (Menggunakan Spark SQL)")
print("="*70)
# Mendaftarkan DataFrame sebagai Temporary View untuk bisa di-query pakai SQL
df.createOrReplaceTempView("tabel_nilai")

ringkasan_sql = spark.sql("""
    SELECT 
        MataKuliah, 
        COUNT(NIM) AS Jumlah_Mahasiswa, 
        ROUND(AVG(Nilai), 2) AS Rata_rata_Nilai, 
        MAX(Nilai) AS Nilai_Tertinggi, 
        MIN(Nilai) AS Nilai_Terendah
    FROM tabel_nilai
    GROUP BY MataKuliah
""")
ringkasan_sql.show()


print("\n" + "="*70)
print("74. Tentukan mahasiswa dengan nilai rata-rata tertinggi (ranking 1-3)")
print("="*70)
# Menghitung rata-rata nilai per mahasiswa
df_rata_mhs = df.groupBy("NIM", "Nama") \
    .agg(round(avg("Nilai"), 2).alias("Rata_rata_Nilai"))

# Mendefinisikan Window Specification untuk membuat Ranking
windowSpec = Window.orderBy(col("Rata_rata_Nilai").desc())

# Mengaplikasikan fungsi rank() over window
df_ranking = df_rata_mhs.withColumn("Ranking", rank().over(windowSpec))

# Memfilter hanya ranking 1 sampai 3
df_top_3 = df_ranking.filter(col("Ranking") <= 3)
df_top_3.show()


# Menghentikan SparkSession
spark.stop()
