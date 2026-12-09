# دليل التشغيل والضبط (Runbook)

## بيئة التشغيل والتعديلات المطبقة
- تم تشغيل المنصة على GitHub Codespaces (15 GB RAM متاحة وقرص 32 GB) لتجاوز قيود الذاكرة في الأجهزة المحلية الصغيرة[cite: 5].
- ترقية الكلاستر إلى 5 عقد عاملة (`slave1` إلى `slave5`) وتحديث ملف `workers`[cite: 5].
- ضبط إعدادات YARN ومنها `yarn.scheduler.capacity.maximum-am-resource-percent` إلى `0.5` لدعم تشغيل المهام المتزامنة وتفادي تعليق التطبيقات في `ACCEPTED`[cite: 5].
- ضبط مهل `SSHOperator` (`cmd_timeout=900`) وفك تشفير Base64 لمخرجات XCom في `ecom_batch_pipeline.py`[cite: 5].
- عند إعادة تشغيل `hive-server` بعد توقف، يُحذف `/opt/hive/conf/hiveserver2.pid` إذا لزم الأمر، وتُنفذ `MSCK REPAIR TABLE` بعد كتابة الملفات الجديدة من Spark[cite: 5].
