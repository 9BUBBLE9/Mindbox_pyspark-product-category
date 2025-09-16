# product_category_spark.py

import os
import sys

# === ЯВНО УКАЗЫВАЕМ ПУТИ ДЛЯ WINDOWS ===
os.environ['HADOOP_HOME'] = r'C:\hadoop'
os.environ['PATH'] = r'C:\hadoop\bin;' + os.environ.get('PATH', '')
os.environ['PYSPARK_PYTHON'] = sys.executable  # Использует текущий Python (из venv)

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.sql.functions import col
import unittest
import logging

# Скрываем лишние логи
logging.getLogger("py4j").setLevel(logging.ERROR)


def get_product_category_pairs(products_df, categories_df, product_category_df):
    """
    Возвращает датафрейм со всеми парами "Имя продукта – Имя категории"
    и добавляет продукты, у которых нет категорий (с NULL в колонке категории).

    :param products_df: DataFrame с колонками ['product_id', 'product_name']
    :param categories_df: DataFrame с колонками ['category_id', 'category_name']
    :param product_category_df: DataFrame с колонками ['product_id', 'category_id']
    :return: DataFrame с колонками ['product_name', 'category_name']
    """

    # Джойним продукты с их категориями через связующую таблицу
    product_with_category = products_df \
        .join(product_category_df, on="product_id", how="left") \
        .join(categories_df, on="category_id", how="left") \
        .select(
            col("product_name"),
            col("category_name")
        )

    return product_with_category


class TestProductCategoryPairs(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("TestProductCategory") \
            .master("local[2]") \
            .config("spark.hadoop.hadoop.home.dir", "C:/hadoop") \
            .config("spark.sql.adaptive.enabled", "false") \
            .config("spark.ui.enabled", "false") \
            .config("spark.driver.host", "127.0.0.1") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.default.parallelism", "2") \
            .getOrCreate()

        # Схемы
        cls.product_schema = StructType([
            StructField("product_id", IntegerType(), True),
            StructField("product_name", StringType(), True)
        ])

        cls.category_schema = StructType([
            StructField("category_id", IntegerType(), True),
            StructField("category_name", StringType(), True)
        ])

        cls.pc_schema = StructType([
            StructField("product_id", IntegerType(), True),
            StructField("category_id", IntegerType(), True)
        ])

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, 'spark'):
            cls.spark.stop()

    def test_products_with_and_without_categories(self):
        # Данные
        products_data = [
            (1, "Молоко"),
            (2, "Хлеб"),
            (3, "Яблоки"),
            (4, "Сыр"),
            (5, "Кофе")
        ]

        categories_data = [
            (101, "Молочные продукты"),
            (102, "Выпечка"),
            (103, "Фрукты"),
            (104, "Сыры")
        ]

        product_category_data = [
            (1, 101),  # Молоко → Молочные продукты
            (2, 102),  # Хлеб → Выпечка
            (3, 103),  # Яблоки → Фрукты
            (4, 104),  # Сыр → Сыры
            # Кофе (id=5) — без категории
        ]

        # Создаём датафреймы
        products_df = self.spark.createDataFrame(products_data, self.product_schema)
        categories_df = self.spark.createDataFrame(categories_data, self.category_schema)
        product_category_df = self.spark.createDataFrame(product_category_data, self.pc_schema)

        # Вызываем метод
        result_df = get_product_category_pairs(products_df, categories_df, product_category_df)

        # Собираем результат в список
        result = result_df.collect()

        # Проверяем количество строк — должно быть 5 (все продукты)
        self.assertEqual(len(result), 5)

        # Проверяем, что у Кофе категория NULL
        coffee_row = [r for r in result if r["product_name"] == "Кофе"][0]
        self.assertIsNone(coffee_row["category_name"])

        # Проверяем остальные пары
        expected_pairs = {
            ("Молоко", "Молочные продукты"),
            ("Хлеб", "Выпечка"),
            ("Яблоки", "Фрукты"),
            ("Сыр", "Сыры"),
            ("Кофе", None)
        }

        actual_pairs = set((r["product_name"], r["category_name"]) for r in result)
        self.assertEqual(actual_pairs, expected_pairs)

    def test_no_categories_at_all(self):
        # Только продукты, связи и категории пустые
        products_data = [(1, "Товар1"), (2, "Товар2")]
        categories_data = []
        product_category_data = []

        products_df = self.spark.createDataFrame(products_data, self.product_schema)
        categories_df = self.spark.createDataFrame(categories_data, self.category_schema)
        product_category_df = self.spark.createDataFrame(product_category_data, self.pc_schema)

        result_df = get_product_category_pairs(products_df, categories_df, product_category_df)
        result = result_df.collect()

        self.assertEqual(len(result), 2)
        for r in result:
            self.assertIsNone(r["category_name"])

    def test_no_products(self):
        products_data = []
        categories_data = [(101, "Категория1")]
        product_category_data = []

        products_df = self.spark.createDataFrame(products_data, self.product_schema)
        categories_df = self.spark.createDataFrame(categories_data, self.category_schema)
        product_category_df = self.spark.createDataFrame(product_category_data, self.pc_schema)

        result_df = get_product_category_pairs(products_df, categories_df, product_category_df)
        result = result_df.collect()

        self.assertEqual(len(result), 0)


if __name__ == "__main__":
    unittest.main()