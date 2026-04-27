from pyspark.sql import SparkSession
from pyspark.sql.functions import col

jdbc_url = "jdbc:mysql://217.61.57.46:3306/olympic_dataset"
jdbc_table = "athlete_bio"
jdbc_user = "neo_data_admin"
jdbc_password = "Proyahaxuqithab9oplp"

spark = SparkSession.builder \
    .config("spark.jars", "mysql-connector-j-8.0.32.jar") \
    .appName("JDBCToKafka") \
    .getOrCreate()

def read_athletes_bio(table_name):
    df = spark.read.format('jdbc').options(
        url=jdbc_url,
        driver='com.mysql.cj.jdbc.Driver',
        dbtable=table_name,
        user=jdbc_user,
        password=jdbc_password) \
        .load()

    df_clear = df.where(col('height').isNotNull() & col('weight').isNotNull() &
                        col("height").rlike(r"^[0-9]+(\.[0-9]+)?$") &
                        col('weight').rlike("^[0-9]+$"))

    return df_clear

def read_event_results(table_name):
    df = spark.read.format('jdbc').options(
        url=jdbc_url,
        driver='com.mysql.cj.jdbc.Driver',
        dbtable=table_name,
        user=jdbc_user,
        password=jdbc_password) \
        .load()

    return df

if __name__ == '__main__':
    res_df = read_athletes_bio(jdbc_table)

    res_df.where(res_df['athlete_id'].isin([64808])).show()
