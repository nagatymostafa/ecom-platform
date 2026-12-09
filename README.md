# E-Commerce Data Platform

منصة بيانات متكاملة لمعالجة بيانات التجارة الإلكترونية (Olist) عبر مسار Batch يومي ومسار Streaming لحظي باستخدام Hadoop HDFS وYARN وSpark وHive وKafka وApache Airflow[cite: 5].

## المعمارية والمكونات
- **Ingestion:** تحميل ملفات Olist الخام إلى HDFS وإثراء أسعار الصرف تاريخياً من Frankfurter API (`BRL` إلى `USD` و`EUR`)[cite: 5].
- **Processing & Storage:** معالجة البيانات بـ Spark على YARN وتقسيمها في طبقات Raw وSilver وGold مع منع التكرار (`partitionOverwriteMode=dynamic`) واختبار `BroadcastHashJoin` و`Partition Pruning`[cite: 5].
- **Warehouse & Analytics:** جداول Hive 4.0.1 على محرك Tez وحساب مؤشرات الأداء (`kpi_daily_sales` و`kpi_top_products` و`kpi_customer_geo`) وأسئلة البيزنس الخمسة[cite: 5].
- **Streaming:** تدفق طلبات ما بعد `2018-08-01` عبر Kafka (`ecom.orders`) ومعالجتها بـ Spark Structured Streaming بمخرجين (Parquet مقسّم بـ `event_date` ونافذة إيرادات كل 5 دقائق) مع حفظ الحالة في Checkpoints[cite: 5].
- **Orchestration:** جدولة `ecom_batch_pipeline` و`ecom_streaming_session` عبر Airflow 2.10.5 باستخدام `SSHOperator` وفحص جودة البيانات (`dq_check.py`)[cite: 5].

## التشغيل والإيقاف
- تشغيل الكلاستر: `docker compose -f infra/docker-compose.yml up -d` (أو تشغيل الحاويات الـ 12 في بيئة العمل)[cite: 5].
- إيقاف الكلاستر: `docker compose -f infra/docker-compose.yml down`[cite: 5].
