# PySpark: Product-Category Pairs with Tests

> Метод на PySpark, который возвращает все пары "Имя продукта – Имя категории" и имена всех продуктов, у которых нет категорий. Включает юнит-тесты.

## Что делает метод?

Функция `get_product_category_pairs` принимает три датафрейма:

- `products_df` — продукты (`product_id`, `product_name`)
- `categories_df` — категории (`category_id`, `category_name`)
- `product_category_df` — связи (`product_id`, `category_id`)

Возвращает **один датафрейм** с колонками:

- `product_name`
- `category_name` (может быть `NULL`, если у продукта нет категории)

Таким образом, в результате будут **все продукты**, даже те, у которых **нет ни одной категории**.

---

## Тесты

Включены 3 юнит-теста:

1. Продукты с категориями + один без категории
2. Только продукты (без категорий и связей)
3. Пустой список продуктов

Запуск:

```bash
python product_category_spark.py
```
## Как запустить локально (Windows)

Установить Python 3.11 (похоже последний pyspark не совместим с python 3.13+)
Создать папку C:\hadoop\bin\ и положить туда winutils.exe
```bash
mkdir C:\tmp\hive
C:\hadoop\bin\winutils.exe chmod 777 C:\tmp\hive
```
```bash (в папке проекта)
python -m venv pyspark_env
pyspark_env\Scripts\activate
pip install pyspark==3.5.1
python product_category_spark.py
```
