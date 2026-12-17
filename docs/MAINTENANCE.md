# Caro Download — maintenance guide

## Layout
- `server.js`, `package.json`: server and package files.
- `Dockerfile`, `Dockerfile.txt`, `packages.txt`: deployment-related files.
- `STApp (1).apk`: tracked APK artifact.

## Cleanup policy
The two Dockerfile paths have different Git blob hashes. Keep both until deployment references are checked. Preserve existing download URLs; consider release assets for future APK distribution.

## سلامة روابط التنزيل

تحقق من بقاء اسم الملف المنشور وترميزه في الرابط وبصمته قبل وبعد تغييرات التوثيق. تعتمد صفحة GitHub Pages على الفرع الرئيسي. حافظ على ترويسة إعدادات المساحة في README، واستبعد ملفات الأسرار من أي حزمة نشر.
