# من Python Generator لحد NiFi FlowFile

## 1. بايثون بيولّد إيه؟

المحاكي بيختار لكل عميل أوردر فيه من 1 لـ5 أصناف من منيو المطعم. كل صنف بيروح طابور محطته، ويبدأ تحضير لما مكان يفضى. **كل رسالة بتحكي حدث واحد**. أوردر فيه برجر وبطاطس بيطلع له 6 رسائل أصناف على مدار تحضيره: لكل صنف رسالة عند الطلب، وواحدة عند بداية التحضير، وواحدة لما يجهز.

ده أول حدث فعلي من عيّنة الـgenerator في `dataset/part-1.jsonl`، متنسّق للقراءة:

```json
{
  "event_id": "6f3e172f-b405-4d37-b44b-9ad1c38c074d-E1",
  "session_id": "6f3e172f-b405-4d37-b44b-9ad1c38c074d",
  "event_type": "placed",
  "event_time": "2026-01-01T12:00:00+00:00",
  "item_id": "6f3e172f-b405-4d37-b44b-9ad1c38c074d-I1",
  "order_id": "6f3e172f-b405-4d37-b44b-9ad1c38c074d-O1",
  "order_size": 1,
  "item_name": " chicken burger ",
  "category": "burgers",
  "station_id": "grill",
  "sla_seconds": "360"
}
```

| الحقل | معناه في المثال |
|---|---|
| `session_id` | معرّف يوم المحاكاة. كل أوردرات اليوم بتشترك فيه. |
| `order_id` | الأوردر كله. النهاية `O1` معناها أول أوردر في اليوم. |
| `item_id` | نسخة واحدة من صنف. النهاية `I1` معناها أول قطعة. اتنين برجر في نفس الأوردر ليهم معرّفين مختلفين. |
| `event_id` | معرّف الحدث نفسه. `E1` و`E2` حدثين مختلفين ممكن يخصّوا نفس القطعة. |
| `event_type` | `placed` = اتطلب، `preparing` = بدأ التحضير، `ready` = جهز. |
| `event_time` | وقت الحدث على ساعة المطعم المُحاكاة. `+00:00` يعني UTC. |
| `order_size` | عدد القطع في الأوردر كله. هنا قطعة واحدة. |
| `item_name` | اسم الصنف. بايثون بيتعمّد يبعته بحروف صغيرة ومسافات حوالين الاسم عشان يبان دور التنظيف. |
| `category` | فئة الصنف، هنا برجر. Spark بيستخدمها لحساب متوسط التحضير لكل فئة. |
| `station_id` | المحطة المسؤولة عن التحضير، هنا الجريل. |
| `sla_seconds` | الوقت المسموح لتحضير القطعة من بداية `preparing`. هنا 360 ثانية، وبايثون بعتها كنص. |

**تتبّع نفس البرجر في العيّنة:** اتطلب وبدأ تحضيره الساعة 12:00:00 لأن الجريل كان متاح. حدث الجاهزية حصل الساعة 12:04:02. الـ`item_id` والـ`order_id` ثابتين في التلات رسائل، وكل رسالة ليها `event_id` خاص بيها.

**رسائل اليوم:** بايثون كمان بيبعت `CLOCK` كل 5 ثواني محاكاة، و`FINAL` لما اليوم يقفل والمطبخ يخلّص كل الأصناف. كل واحدة فيها بس `event_id` و`session_id` و`event_type` و`event_time`. وفيه رسالة عرض منفصلة نوعها `BROKEN` عشان تجرّب مسار الرفض.

## 2. نفس الحدث جوه Kafka وNiFi

بايثون بيبعت الحدث لـ`kitchen.raw`. الـ**Value** هي الـJSON اللي فوق متشفّرة UTF-8، والـ**Key** هو `item_id` للصنف أو `session_id` لرسائل اليوم. في إعداد المشروع، **Read raw orders** بيستخدم `ConsumeKafka` بوضع `FLOW_FILE`، فكل رسالة Kafka بتدخل NiFi كـFlowFile واحدة.

| جزء الـFlowFile | شكله لحظة الاستلام |
|---|---|
| **Content** | محتوى الرسالة نفسه: الـJSON الكامل اللي فوق، بما فيه المسافات في اسم البرجر. |
| **Attributes** | بيانات وصفية منفصلة عن الـJSON، قيمها نصوص. مثلًا `kafka.topic = kitchen.raw`، و`kafka.partition = 0`، و`kafka.key` قيمته نفس معرّف القطعة المنتهي بـ`I1`. |
| **kafka.offset** | Attribute بيسجّل مكان الرسالة داخل الـpartition. Kafka بيدّيها الرقم وقت النشر، فملف العيّنة وحده مافيهوش قيمة نقدر ننقلها. |
| **uuid** | معرّف NiFi للـFlowFile نفسها. تقدر تتتبّع حدث المطعم بين الأنظمة باستخدام `event_id` اللي جوه الـContent. |

## 3. إيه اللي بيتغيّر بعد الاستلام؟

1. **Normalize and check menu** بيعدّل الـ**Content**. في المثال، `" chicken burger "` تبقى `"Chicken Burger"`، و`"burgers"` تبقى `"Burgers"`، و`"grill"` تبقى `"GRILL"`، و`"placed"` تبقى `"PLACED"`. كمان `"360"` تتحوّل للرقم `360`، ووقت UTC ينتهي بـ`Z`.
2. نفس الـprocessor بيضيف **Attribute** اسمه `message.key`. للبرجر قيمته معرّف القطعة. **Publish cleaned** بياخد منه مفتاح رسالة Kafka الخارجة.
3. **Validate event schema** بيقرأ المحتوى المنظّف ويتحقق من شكله وأنواع حقوله. الحدث السليم بيروح لـ`kitchen.cleaned`. لو دخل مثال `BROKEN`، سكريبت التنظيف بيبعته لمسار `kitchen.invalid`، والـContent بيبقى فيه `reason` بقيمة `Unknown event_type` و`original` فيه نص الرسالة الأصلية.

## 4. مثال الكولا من شاشة Data Pipeline Monitor

الأوردر `O487` فيه 5 قطع. الرسالة دي تخص قطعة واحدة منهم، الكولا `I1545`، لحظة ما محطة المشروبات بدأت تحضّرها. الداشبورد بيطابق النسختين باستخدام نفس `event_id` المنتهي بـ`E5239`.

### Raw event — kitchen.raw

```json
{
  "event_id": "672b4fc4-d749-400a-a9b8-ffe655eee0b7-E5239",
  "session_id": "672b4fc4-d749-400a-a9b8-ffe655eee0b7",
  "event_type": "preparing",
  "event_time": "2026-12-05T14:11:17+00:00",
  "item_id": "672b4fc4-d749-400a-a9b8-ffe655eee0b7-I1545",
  "order_id": "672b4fc4-d749-400a-a9b8-ffe655eee0b7-O487",
  "order_size": 5,
  "item_name": " cola ",
  "category": "drinks",
  "station_id": "drinks",
  "sla_seconds": "75"
}
```

### After NiFi — kitchen.cleaned

```json
{
  "event_id": "672b4fc4-d749-400a-a9b8-ffe655eee0b7-E5239",
  "session_id": "672b4fc4-d749-400a-a9b8-ffe655eee0b7",
  "event_time": "2026-12-05T14:11:17Z",
  "event_type": "PREPARING",
  "station_id": "DRINKS",
  "category": "Drinks",
  "item_name": "Cola",
  "sla_seconds": 75,
  "order_id": "672b4fc4-d749-400a-a9b8-ffe655eee0b7-O487",
  "item_id": "672b4fc4-d749-400a-a9b8-ffe655eee0b7-I1545",
  "order_size": 5
}
```

| الحقل | قبل NiFi | بعد NiFi |
|---|---|---|
| `event_type` | `"preparing"` | `"PREPARING"` |
| `item_name` | `" cola "` | `"Cola"` حسب المنيو، بعد إزالة المسافات |
| `station_id` / `category` | `"drinks"` / `"drinks"` | `"DRINKS"` رمز المحطة، و`"Drinks"` اسم الفئة |
| `event_time` | ينتهي بـ`+00:00` | ينتهي بـ`Z`، والاتنين نفس اللحظة بتوقيت UTC |
| `sla_seconds` | `"75"` نص | `75` رقم، وهو حد التحضير بالثواني |

المعرّفات الأربعة وحجم الأوردر فضلوا زي ما هم. ترتيب الحقول في JSON ممكن يتغيّر من غير ما يتغيّر معناها. اللي ظاهر في الصورتين هو **محتوى الرسالة**؛ الـFlowFile Attributes زي `kafka.offset` بتتنقل بشكل منفصل.

**للمناقشة:** لو عايز تعرف «البرجر بدأ تحضيره إمتى؟» بص على `event_type` و`event_time` في الـContent. لو عايز تعرف «NiFi قرا الرسالة دي منين؟» بص على `kafka.topic` و`kafka.partition` و`kafka.offset` في الـAttributes.
