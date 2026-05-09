import joblib
import json
import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, udf, to_json, struct
from pyspark.sql.types import StructType, StructField, DoubleType, IntegerType, StringType
import os

model = joblib.load("models/fraud_model.pkl")
scaler = joblib.load("models/scaler.pkl")

def predict_fraud(amount, *v_features):
    try:
        amount_scaled = scaler.transform([[amount]])[0][0]
        features = list(v_features) + [amount_scaled]
        features_array = np.array(features).reshape(1, -1)
        prediction = model.predict(features_array)[0]
        probability = model.predict_proba(features_array)[0][1]
        return f"{'FRAUD' if prediction == 1 else 'LEGITIMATE'}|{round(float(probability * 100), 1)}|{round(float(amount), 2)}"
    except Exception as e:
        return f"ERROR|0|0"

spark = SparkSession.builder \
    .appName("FraudDetection") \
    .config("spark.jars", "jars/spark-sql-kafka-0-10_2.12-3.5.3.jar,jars/kafka-clients-3.4.0.jar,jars/spark-token-provider-kafka-0-10_2.12-3.5.3.jar,jars/commons-pool2-2.11.1.jar") \
    .config("spark.sql.shuffle.partitions", "1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema_fields = [StructField(f"V{i}", DoubleType(), True) for i in range(1, 29)]
schema_fields.append(StructField("Amount", DoubleType(), True))
schema_fields.append(StructField("Class", IntegerType(), True))
schema = StructType(schema_fields)

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

parsed = raw_stream.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

v_cols = [col(f"V{i}") for i in range(1, 29)]
predict_udf = udf(predict_fraud, StringType())

predictions = parsed.withColumn(
    "result",
    predict_udf(col("Amount"), *v_cols)
)

output = predictions.select(
    to_json(struct(col("result"), col("Class"))).alias("value")
)

query = output.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "predictions") \
    .option("checkpointLocation", "data/checkpoints") \
    .outputMode("append") \
    .start()

print("Spark Streaming started. Reading transactions and writing predictions...")
query.awaitTermination()