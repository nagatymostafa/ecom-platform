# عقد البيانات ومصادرها

- **المصدر الأساسي:** Brazilian E-Commerce Public Dataset by Olist على Kaggle (99,441 طلباً و112,650 بند طلب؛ راجع صفحة Dataset الرسمية على Kaggle لتوثيق الرخصة المحددة للملف)[cite: 5].
- **مصدر الإثراء (REST API):** Frankfurter API (`/v1/{date}?base=BRL&symbols=USD,EUR` — أسعار صرف مرجعية للبنك المركزي الأوروبي)[cite: 5].
- **تاريخ الفصل (Cutoff Date):** `2018-08-01` (ما قبله يعالج في مسار Batch مثل `2018-07-24`، وما بعده يبث في مسار Streaming)[cite: 5].

## تعيين الأعمدة وقواعد التنظيف
| الكيان | الأعمدة الأساسية | المصدر | قواعد التنظيف والاشتقاق |
| :--- | :--- | :--- | :--- |
| `customers` | `customer_id`, `country`, `city`, `state` | `olist_customers_dataset.csv` | استبعاد `customer_id` الفارغ، إزالة التكرار، تعيين `country = 'Brazil'` وتنظيف المدينة والولاية[cite: 5]. |
| `products` | `product_id`, `product_name`, `category` | `olist_products_dataset.csv` + `product_category_name_translation.csv` | تعويض الفئات الفارغة بـ `unknown`، ترجمة الفئة للإنجليزية، واشتقاق `product_name` بصيغة `category_substring(product_id, 1, 8)`[cite: 5]. |
| `orders` | `order_id`, `customer_id`, `order_ts`, `order_status` | `olist_orders_dataset.csv` | تحويل `order_purchase_timestamp` إلى `TIMESTAMP`، اشتقاق `order_date`، واستبعاد الحالات `unavailable` والمعرفات الفارغة[cite: 5]. |
| `order_lines` | `order_id`, `order_item_id`, `product_id`, `quantity`, `unit_price`, `line_amount` | `olist_order_items_dataset.csv` | إبقاء `order_item_id`، منع التكرار على `(order_id, order_item_id)`، وحذف أي صف `price <= 0` مع `quantity = 1`[cite: 5]. |
