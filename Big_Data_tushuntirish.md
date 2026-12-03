# Big Data Analytics — mavzular, g'oyalar va hisob-kitoblar

Bu qo'llanma 1–12-hafta ma'ruzalari asosida yozilgan (8-hafta fayli papkada yo'q). Har bir mavzu bir xil tartibda tushuntiriladi:

- **G'oya** — oddiy tilda, misol yoki o'xshatish bilan.
- **Rasm** — jarayonni ko'z bilan ko'rish uchun.
- **Formula va hisob** — qadamma-qadam, raqamlar kompyuterda tekshirilgan.
- **Real hayotda** — bu usul qayerda ishlatiladi.
- **Imtihon maslahati** — ko'p uchraydigan xatolar.

**Baholash:** Midterm 48%, Final 50%, 2 ta uy vazifasi 2%. Imtihondagi hisob masalalari eng muhim qism.

**Mundarija**

1. Big Data va Cloud Computing
2. MapReduce (Word Count, Combine, Inverted Index, PageRank, Matritsa)
3. Hadoop (HDFS, JobTracker, Partitioner)
4. Collaborative Filtering va Jaccard o'xshashligi
5. K-means klasterlash va Silhouette
6. Data Mining turlari
7. Frequent Patterns va Apriori
8. Klassifikatsiya asoslari
9. Decision Tree va Information Gain
10. Modelni baholash (Confusion matrix, Precision, Recall, F1)
11. Ensemble: Bagging, Boosting, AdaBoost
12. Neyron tarmoqlar, Least Squares, Gradient Descent
13. Back Propagation (to'liq ishlangan misollar)
14. Mini-batch amaliyoti, BP isboti, Cross-entropy, Deep Learning (12-hafta)
15. Imtihon uchun formulalar ro'yxati
16. Mashq masalalar (javoblari bilan)
17. Uy vazifalari yechimlari (HW1, HW2)
18. Uy vazifasi uslubidagi mashq masalalar (javoblari bilan)
    - **Variant A** (HW1 uslubida), H1–H5: Apriori, Inverted Index va PageRank, Jaccard, Decision Tree, Confusion Matrix — 87-bet, vizual sharh: 96-bet
    - **Variant B** (HW2 uslubida), H6–H9: True/False, Least Squares, AdaBoost, Backprop — 88-bet, vizual sharh: 96-bet
    - **Variant C** (Back Propagation chuqurroq), H10–H14 — 100-bet, vizual sharh: 106-bet
    - **Variant D** (Apriori va Decision Tree chuqurroq), H15–H19 — 108-bet, vizual sharh: 114-bet
    - **Variant E** (MapReduce va AdaBoost chuqurroq), H20–H25 — 116-bet, vizual sharh: 123-bet
    - **Variant F** (Neyron tarmoqlar, Least Squares, Gradient Descent), H26–H31 — 125-bet, vizual sharh: 131-bet
    - **Variant G** (K-means va Jaccard), H32–H37 — 133-bet, vizual sharh: 139-bet
    - **Variant H** (Data Mining turlari va klassifikatsiya), H38–H43 — 141-bet, vizual sharh: 147-bet
    - **Variant I** (Hadoop va Cloud Computing), H44–H49 — 149-bet, vizual sharh: 155-bet
    - **Variant J** (Cross-entropy va Deep Learning), H50–H55 — 157-bet, vizual sharh: 163-bet
    - **Variant K** (RNN va NLP), H56–H63 — 165-bet, vizual sharh: 174-bet
19. RNN va NLP: RNN, LSTM, GRU, matnni qayta ishlash, TF-IDF, embeddings, tokenizatsiya (BPE, WordPiece) — 178-bet
    - **Mashq masalalar** R1–R5 (RNN, LSTM, GRU), N1–N7 (NLP, tokenizatsiya) — 188-bet, javoblar: 192-bet

---

## 1. Big Data va Cloud Computing (1-hafta)

### G'oya
"Big Data" — bitta kompyuter saqlay olmaydigan yoki o'z vaqtida qayta ishlay olmaydigan darajada katta ma'lumot. Masalan, telefon operatorida har bir qo'ng'iroq, SMS va internet sessiyasi yozuv qoldiradi: kuniga milliardlab qator. Bunday hajmni bitta serverda tahlil qilib bo'lmaydi. Ish ko'p kompyuterga bo'lib beriladi.

Slayddagi JSON yozuvi aynan shunday qo'ng'iroq yozuvi:
```
{"S_id": "xx", "R_id": "yy", "S_time": "20201010150021", "E_time": "20201010150313",
 "S_cid": "aa", "R_cid": "bb"}
```
`S_id` — qo'ng'iroq qilgan, `R_id` — qabul qilgan, `S_time`/`E_time` — boshlanish va tugash vaqti (2020-10-10 15:00:21 → 15:03:13, ya'ni 2 daqiqa 52 soniya), `S_cid`/`R_cid` — ikkala tomon ulangan bazaviy stansiyalar. Bazaviy stansiya odamning taxminiy joylashuvini bildiradi.

### Ma'ruzadagi real misol: Seuldagi tungi avtobus
Telefon operatori ma'lumotidan har bir hudud uchun **"tunda shu hududda turgan odamlar soni − shu hududda yashovchilar soni"** hisoblangan. Farq katta bo'lsa, u yerda tunda ko'p odam bor, lekin ular u yerda yashamaydi. Demak ular uyga qaytishi kerak. Tungi avtobus marshruti shu nuqtalardan o'tadigan qilib qayta chizilgan. Ma'lumot to'g'ridan-to'g'ri shahar xizmatini yaxshilagan.

### Big Data tahlili jarayoni

![Big Data tahlili jarayoni](figures/f01_pipeline.svg)

Bosqichlar bir-biriga bog'liq. Masalan, algoritm yomon natija bersa, ko'pincha muammo o'zgaruvchilarni noto'g'ri tanlashda bo'ladi va orqaga qaytish kerak. Shuning uchun jarayon **sinov-xato (trial & error)** bilan takrorlanadi.

### Cloud Computing
Katta hisoblash quvvati va xotira talab qiladigan ishlar shaxsiy kompyuterda emas, markaziy serverlarda (bulutda) bajariladi.

**Google nega o'z tizimini qurdi?**
- Web hajmi har yili kamida 2 barobar o'sadi. Butun Web'ni qidirish uchun indekslash kerak.
- Tijoriy ma'lumotlar bazasi (DBMS) faqat ma'lum chegaragacha kengayadi, juda qimmat. Kuchi yetmasa, yangi, yanada qimmat server sotib olish kerak.
- Google qimmat super-server o'rniga minglab **arzon oddiy kompyuter (commodity PC)** ishlatgan: 2006-yilda ~450 000 PC, 2008-yilda 200+ klaster (har birida 1000–5000 PC), 2009-yilda 50 milliard sahifa indekslangan. Bu Yahoo'ga nisbatan ancha arzon bo'lgan.

**Uchta asosiy muammo va yechim:**

| Muammo | Ma'nosi | Google yechimi |
|---|---|---|
| Transparency | Taqsimlangan dastur yozish juda qiyin | MapReduce: dasturchi faqat Map va Reduce yozadi |
| Fault tolerance | Minglab arzon kompyuterda doim nimadir buziladi | GFS ma'lumotni nusxalaydi, vazifa qayta ishga tushadi |
| Scalability | Ko'proq ma'lumot = ko'proq qurilma | Shunchaki yangi arzon PC qo'shiladi |

**Google steki:** Linux → GFS (fayl tizimi) → BigTable (taqsimlangan DB) → MapReduce.
**Hadoop steki (ochiq kodli nusxa):** Linux → HDFS → HBase → MapReduce → Hive (SQL), Pig.

> **Real hayotda:** Bugun bu g'oya Amazon Web Services, Google Cloud, Microsoft Azure kabi bulut xizmatlariga aylangan. Kompaniya o'z serverini sotib olmay, kerakli soat davomida mingta kompyuterni ijaraga oladi.

---

## 2. MapReduce

### G'oya
O'xshatish: kutubxonadagi 1 million kitobda har bir so'z necha marta uchrashini sanash kerak. Bitta odam yillab sanaydi. Lekin 1000 odamga kitoblarni bo'lib bersak (**Map**), har biri o'z qismini sanaydi. Keyin "a" harfi bilan boshlanadigan so'zlar natijasini bir kishi, "b" harfidagilarni boshqa kishi yig'adi (**Shuffle**), va ular yakuniy sonni chiqaradi (**Reduce**).

Hamma narsa **(kalit, qiymat)** juftligi ko'rinishida ishlaydi:
```
Map:     (K_in, V_in)              →  list(K_inter, V_inter)
Reduce:  (K_inter, list(V_inter))  →  list(K_out, V_out)
```
Bosqichlar: **Input → Map → Shuffle & Sort → Reduce → Output**. Dasturchi faqat Map va Reduce funksiyasini yozadi. Taqsimlash, tarmoq, nosozlik va yuklamani muvozanatlash Hadoop zimmasida.

### 2.1 Word Count (so'z sanash)

![MapReduce Word Count](figures/f02_wordcount.svg)

Kirish: 3 ta qator (har biri alohida Mapper'ga boradi)
```
"the quick brown fox"
"the fox ate the mouse"
"how now brown cow"
```
**1-qadam: Map** — har bir so'z uchun (so'z, 1):
```
Mapper1: (the,1) (quick,1) (brown,1) (fox,1)
Mapper2: (the,1) (fox,1) (ate,1) (the,1) (mouse,1)
Mapper3: (how,1) (now,1) (brown,1) (cow,1)
```
**2-qadam: Shuffle & Sort** — bir xil kalitlar yig'iladi:
```
the → [1, 1, 1]    brown → [1, 1]    fox → [1, 1]
quick → [1], ate → [1], mouse → [1], how → [1], now → [1], cow → [1]
```
**3-qadam: Reduce** — ro'yxat qo'shiladi:
```
the=3, brown=2, fox=2, quick=1, ate=1, mouse=1, how=1, now=1, cow=1
```
Java kodida `map()` har bir token uchun `out.collect(word, ONE)` chaqiradi. `reduce()` esa `sum += values.next()` qilib, `(key, sum)` chiqaradi. `main()` dagi `setCombinerClass(ReduceClass)` — Reducer Combiner sifatida ham ishlatiladi degani.

### 2.2 Combine funksiyasi
Combine — **har bir mashinaning ichida**, ma'lumot tarmoqqa chiqmasdan oldin ishlaydigan "kichik Reduce". Uning maqsadi Map natijasini kichraytirish va tarmoq orqali uzatish (shuffle) xarajatini kamaytirish.

**Slayddagi misol:**
- 1-mashina: "Financial, IMF, Economics, Crisis" va "Financial, IMF, Crisis" → Map **7 juftlik** chiqaradi → Combine: Financial 2, IMF 2, Economics 1, Crisis 2 → **4 juftlik**.
- 2-mashina: "Economics, Harry", "Financial, Harry, Potter, Film", "Crisis, Harry, Potter" → **9 juftlik** → Combine: Economics 1, Harry 3, Financial 1, Potter 2, Film 1, Crisis 1 → **6 juftlik**.
- Reduce oldidan har bir kalit uchun ro'yxat tuziladi: Financial → [2, 1], Crisis → [2, 1]...
- Reduce natijasi: Financial 3, Crisis 3, Harry 3, IMF 2, Potter 2, Economics 2, Film 1.

![Combine samarasi](figures/f03_combine.svg)

Tarmoq orqali 16 o'rniga 10 juftlik ketdi: (16 − 10)/16 = 37.5% kam. Real ma'lumotda "the" so'zi bitta mashinada million marta uchrashi mumkin. Combine'siz million juftlik, Combine bilan bitta juftlik yuboriladi.

> **Imtihon maslahati:** Combine faqat assotsiativ va kommutativ amallarda (yig'indi, maksimum, minimum) to'g'ri ishlaydi. O'rtacha qiymatni to'g'ridan-to'g'ri combine qilib bo'lmaydi: avg(avg(1,2), avg(3)) = avg(1.5, 3) = 2.25, lekin to'g'ri javob avg(1,2,3) = 2. Buning uchun (yig'indi, son) juftligi yuboriladi.

### 2.3 Inverted Index (teskari indeks)
Maqsad: har bir so'z qaysi fayllarda borligini topish. Kitob oxiridagi "Predmet ko'rsatkichi" xuddi shunday ishlaydi.
```
Map:     har bir so'z uchun → (so'z, fayl_nomi)
Combine: har bir so'z uchun fayl nomlarini takrorlanmas qilish
Reduce:  (so'z, [fayllar]) → (so'z, tartiblangan fayllar)
```
H.txt = "to be or not to be", S.txt = "be not afraid of greatness":
```
be → (H.txt, S.txt)    not → (H.txt, S.txt)    to → (H.txt)    or → (H.txt)
afraid → (S.txt)       of → (S.txt)            greatness → (S.txt)
```
> **Real hayotda:** Google'da "big data" deb qidirsangiz, Google barcha sahifalarni qayta o'qimaydi. U oldindan tuzilgan teskari indeksdan "big" va "data" so'zlari bor sahifalar ro'yxatini oladi va kesishmasini topadi. Shuning uchun javob soniyaning ulushida keladi.

### 2.4 Google PageRank

**G'oya:** muhim sahifaga ko'p muhim sahifa link beradi. Bu ilmiy maqolalarga o'xshaydi: ko'p iqtibos olgan maqola muhim, nufuzli maqoladan olingan iqtibos esa yanada qimmatli.

**Formula:**
```
r_i = d · Σ (r_j / c_j)  +  (1 − d) · 1/|D|
         p_j ∈ I(p_i)
```
- `r_i` — i-sahifaning PageRank'i
- `I(p_i)` — i-sahifaga link beradigan sahifalar
- `c_j` — j-sahifadan chiqadigan linklar soni (sahifa o'z "ovozini" linklari o'rtasida teng bo'ladi)
- `|D|` — jami sahifalar soni
- `d` — damping factor (odatda 0.85)

**Random Surfer Model:** foydalanuvchi tasodifan linklarni bosib yuradi. 85% ehtimol bilan joriy sahifadagi linkni bosadi, 15% ehtimol bilan zerikib, tasodifiy sahifaga sakraydi. PageRank = uzoq vaqtdan keyin foydalanuvchining shu sahifada bo'lish ehtimoli. Shuning uchun barcha PageRank'lar yig'indisi 1 ga teng.

**MapReduce'da:**
- **Map:** har bir sahifa o'z PageRank'ini chiquvchi linklariga teng bo'lib tarqatadi: `(qo'shni, r_j / c_j)`.
- **Reduce:** har bir sahifa o'ziga kelgan ulushlarni yig'adi va formulani qo'llaydi.
- Natija o'zgarmay qolguncha (convergence) takrorlanadi.

**Ishlangan misol** (slaydda raqamli misol yo'q, shuning uchun men tuzdim).
3 ta sahifa: A → B, A → C, B → C, C → A. d = 0.85, |D| = 3.
Chiquvchi linklar: c_A = 2, c_B = 1, c_C = 1. Boshlanishda hammasi teng: 1/3 ≈ 0.3333.
`(1 − d)/|D| = 0.15/3 = 0.05`

**1-iteratsiya:**
```
A ga faqat C link beradi (c_C = 1):
r_A = 0.05 + 0.85 · (0.3333/1)              = 0.05 + 0.2833 = 0.3333
B ga faqat A link beradi (c_A = 2):
r_B = 0.05 + 0.85 · (0.3333/2)              = 0.05 + 0.1417 = 0.1917
C ga A (c_A = 2) va B (c_B = 1) link beradi:
r_C = 0.05 + 0.85 · (0.3333/2 + 0.3333/1)   = 0.05 + 0.4250 = 0.4750
```
Tekshirish: 0.3333 + 0.1917 + 0.4750 = 1.0 ✓

**2-iteratsiya** (1-iteratsiya natijalari ishlatiladi):
```
r_A = 0.05 + 0.85 · 0.4750                  = 0.4538
r_B = 0.05 + 0.85 · (0.3333/2)              = 0.1917
r_C = 0.05 + 0.85 · (0.3333/2 + 0.1917)     = 0.3546
```

![PageRank misoli](figures/f04_pagerank.svg)

Grafikdan ko'rinadiki, birinchi iteratsiyalarda qiymatlar tebranadi, ~10 iteratsiyadan keyin barqarorlashadi: **A ≈ 0.388, B ≈ 0.215, C ≈ 0.397**. B eng past, chunki unga faqat A ning yarim ovozi keladi. C ikki manbadan ovoz oladi va eng yuqori.

> **Real hayotda:** PageRank Google qidiruvining dastlabki asosi bo'lgan (Brin va Page, 1998). Xuddi shu g'oya boshqa joylarda ham ishlatiladi: ijtimoiy tarmoqda ta'sirli odamlarni topish, ilmiy maqolalarni reytinglash, bank tranzaksiyalari tarmog'ida shubhali "markaz" hisoblarni aniqlash.

### 2.5 Matritsalar bilan MapReduce

**Qo'shish (A + B):**
```
Map:    kirish <A|B, i, j, qiymat>   →  chiqish <key=(i,j), value=A_ij yoki B_ij>
Reduce: kirish <(i,j), [A_ij, B_ij]> →  chiqish <(i,j), A_ij + B_ij>
```

**Ko'paytirish (A: n×l, B: l×m)** — slayddagi bo'sh joylar javobi. Formula: C_ik = Σ_j A_ij · B_jk.
```
Map:
  A_ij uchun: k = 1..m bo'yicha → <key=(i,k), value=(A, j, A_ij)>
  B_jk uchun: i = 1..n bo'yicha → <key=(i,k), value=(B, j, B_jk)>
Reduce:
  kirish <(i,k), qiymatlar ro'yxati>
  bir xil j li A va B qiymatlarini juftlab ko'paytirib, yig'adi
  chiqish <key=(i,k), value = Σ_j A_ij · B_jk>
```
Nima uchun A_ij m marta yuboriladi? Chunki A ning i-qatoridagi element natija C ning i-qatoridagi **barcha** m ta katakni hisoblashda kerak.

Misol: A = [[1,2],[3,4]], B = [[5,6],[7,8]].
- Kalit (1,1) Reducer'ga keladi: (A,1,1), (A,2,2), (B,1,5), (B,2,7) → j=1: 1·5, j=2: 2·7 → 5 + 14 = **19**.
- Kalit (2,2): (A,1,3), (A,2,4), (B,1,6), (B,2,8) → 3·6 + 4·8 = **50**.

---

## 3. Hadoop (2-hafta)

### HDFS (Hadoop Distributed File System)
- Fayl **128 MB** lik bloklarga bo'linadi.
- Har bir blok odatda **3 nusxada** turli DataNode'larda saqlanadi.
- **NameNode** — metadata saqlaydi: fayl nomlari va bloklar qayerda. Odatda zaxira NameNode ham bo'ladi.
- Katta fayllar va ketma-ket o'qish uchun optimallashtirilgan.
- **Append-only:** faylga faqat oxiridan qo'shish mumkin, o'rtasini o'zgartirib bo'lmaydi.

![HDFS bloklar taqsimoti](figures/f05_hdfs.svg)

Rasmda B1 blokining 3 ta nusxasi to'q ko'k rangda: DataNode 1, 2 va 4 da. Agar DataNode 2 buzilsa, B1 baribir DN1 va DN4 dan o'qiladi. NameNode yo'qolgan nusxani boshqa tugunga avtomatik ko'chiradi.

**Hisob misoli:**
```
1 GB = 1024 MB fayl:
  Bloklar soni      = 1024 / 128 = 8 ta blok
  Nusxalar bilan    = 8 × 3      = 24 ta blok nusxasi
  Diskda egallagani = 1 GB × 3   = 3 GB

1000 MB fayl:
  1000 / 128 = 7.8 → 8 ta blok (yuqoriga yaxlitlanadi; oxirgisi 104 MB)
  HDFS oxirgi blok uchun to'liq 128 MB emas, faqat 104 MB joy egallaydi
```

### MapReduce bajarilishi (Master/Slave)
- **JobTracker** (Master node) — ishni qabul qiladi va vazifalarni tarqatadi.
- **TaskTracker** (Slave node) — vazifani (task instance) bajaradi.
- **Data locality:** Mapper ma'lumot bloki turgan tugunga (yoki o'sha rack'ka) qo'yiladi. Ma'lumotni kodga emas, kodni ma'lumotga olib boriladi, chunki kod kilobaytlar, ma'lumot esa gigabaytlar.
- Mapper natijasini lokal diskka saqlaydi, keyin Reducer'larga yuboradi. Reducer buzilsa, Map'ni qayta bajarmasdan ish tiklanadi.

**Nosozliklar bilan ishlash:**
- Task buzilsa → boshqa tugunda qayta ishga tushiriladi.
- Node buzilsa → undagi vazifalar va u bajargan barcha Map'lar boshqa tugunlarda qayta bajariladi.
- Node sekin ishlasa → shu vazifani boshqa tugun ham bajaradi, tezroq tugatganining natijasi olinadi (**speculative execution**).

**Job Distribution:** dastur `.jar` fayl va XML konfiguratsiya sifatida HDFS'ga qo'yiladi, TaskTracker'lar kodni o'sha yerdan oladi.
**Reporter:** Mapper/Reducer jarayon holatini va hisoblagichlarni xabar qiladi yoki "tirikman" deb signal beradi.

### Partitioner
Map natijasidagi qaysi kalit qaysi Reducer'ga borishini hal qiladi.
```
int getPartition(key, val, numPartitions)
HashPartitioner (standart): partition = key.hashCode() mod numPartitions
```
Misol: 3 ta Reducer, `hash("fox") = 17` → 17 mod 3 = **2** → 2-Reducer. Bir xil kalit doim bir xil Reducer'ga tushadi. Shuning uchun "fox" ning barcha 1 lari bitta joyda yig'iladi.

### Hadoop ekotizimi
- **Pig** (Yahoo) — parallel dasturlash tili.
- **HBase** (Powerset) — yarim strukturali ma'lumot uchun jadval.
- **Hive** (Facebook) — SQL'ga o'xshash so'rov tili. Analitik Java yozmay, SQL bilan MapReduce ishga tushiradi.

> **Real hayotda:** Yahoo va Facebook Hadoop'ni minglab serverli klasterlarda log va foydalanuvchi faolligi tahlili uchun ishlatgan. Pig va Hive aynan shu kompaniyalarda ichki ehtiyoj uchun yaratilgan. Bugun ko'p hollarda Spark ishlatiladi: u xuddi shu g'oyani ma'lumotni xotirada saqlab, ancha tezroq bajaradi.

---

## 4. Collaborative Filtering va Jaccard o'xshashligi

### G'oya
"Senga o'xshagan odamlar yana nimani yoqtirgan?" Do'stingiz bilan bir xil 10 ta filmni yoqtirgan bo'lsangiz, u ko'rgan 11-filmni siz ham yoqtirishingiz ehtimoli katta. Algoritm filmning janri yoki aktyorini bilmaydi. U faqat odamlarning xulq-atvoriga qaraydi.

**Jaccard o'xshashligi:**
```
Jaccard(Ci, Cj) = |Ci ∩ Cj| / |Ci ∪ Cj|
```
Ikkalasida bor elementlar soni, bo'lingan kamida bittasida bor elementlar soniga. Qiymat 0 (umumiy narsa yo'q) va 1 (to'liq bir xil) orasida bo'ladi.

### Ishlangan misol (slayddagi)
```
            M1 M2 M3 M4      to'plam ko'rinishida
Customer1: { 0, 1, 0, 1 }  → {M2, M4}
Customer2: { 1, 0, 1, 0 }  → {M1, M3}
Customer3: { 1, 1, 0, 0 }  → {M1, M2}
Customer4: { 1, 1, 0, 1 }  → {M1, M2, M4}
```
**Barcha juftliklar:**
```
J(C1,C2): ∩ = {}         ∪ = {M1,M2,M3,M4}  → 0/4 = 0
J(C1,C3): ∩ = {M2}       ∪ = {M1,M2,M4}     → 1/3 = 0.33
J(C1,C4): ∩ = {M2,M4}    ∪ = {M1,M2,M4}     → 2/3 = 0.67  ← C1 uchun eng yuqori
J(C2,C3): ∩ = {M1}       ∪ = {M1,M2,M3}     → 1/3 = 0.33
J(C2,C4): ∩ = {M1}       ∪ = {M1,M2,M3,M4}  → 1/4 = 0.25
J(C3,C4): ∩ = {M1,M2}    ∪ = {M1,M2,M4}     → 2/3 = 0.67
```

![Jaccard o'xshashlik matritsasi](figures/f06_jaccard.svg)

**Tavsiya:** C1 ga eng o'xshash odam C4 (0.67). C4 ko'rgan, lekin C1 ko'rmagan film = **M1**. Demak C1 ga M1 tavsiya qilinadi.

**Item-based (film bo'yicha) usul:** ustunlarni olamiz.
```
Movie1: {0,1,1,1} → {C2,C3,C4}
Movie2: {1,0,1,1} → {C1,C3,C4}
Movie3: {0,1,0,0} → {C2}
Movie4: {1,0,0,1} → {C1,C4}
J(M1,M2) = |{C3,C4}| / |{C1,C2,C3,C4}| = 2/4 = 0.5
J(M2,M4) = |{C1,C4}| / |{C1,C3,C4}|    = 2/3 = 0.67
```
M2 ni ko'rgan odamga M4 tavsiya qilish mantiqli.

> **Real hayotda:**
> - **Amazon** "Bu mahsulotni olganlar quyidagilarni ham olgan" bo'limi item-based collaborative filtering'ga asoslangan.
> - **Netflix** 2006–2009-yillarda tavsiya algoritmini 10% yaxshilagan jamoaga 1 million dollar mukofot (Netflix Prize) e'lon qilgan.
> - **Spotify, YouTube** ham "sizga o'xshash tinglovchilar" g'oyasidan foydalanadi.

**Ma'ruzadagi namuna loyiha (vaucherlar):** shaharda 5 ta joy tanlangan. 1-guruhga shu joylarga mashinada boradiganlar kirgan. 2-guruhga shu joylarda yashaydigan yoki tez-tez boradiganlar kirgan (segment). 2-guruhning javob darajasi **3 barobar** yuqori bo'lgan. Xulosa: odamning bitta harakati emas, uning doimiy xulq-atvori yaxshiroq bashorat beradi.

---

## 5. K-means klasterlash (2–3-hafta)

### G'oya
Maktab hovlisida 100 ta o'quvchi tasodifiy turibdi. 2 ta guruhga bo'lish kerak. Ikki joyga bayroq qo'yamiz. Har bir o'quvchi eng yaqin bayroqqa boradi. Keyin har bir bayroqni o'z guruhining o'rtasiga ko'chiramiz. O'quvchilar yana eng yaqin bayroqqa boradi. Hech kim joyini o'zgartirmaguncha davom etamiz. K-means aynan shu.

### Algoritm
1. Obyektlarni k ta bo'sh bo'lmagan guruhga bo'lish (yoki k ta markazni tasodifiy tanlash).
2. Har bir klasterning markazini (centroid = o'rtacha nuqta) hisoblash.
3. Har bir obyektni eng yaqin markazli klasterga o'tkazish.
4. O'zgarish bo'lmasa to'xtash, aks holda 2-qadamga qaytish.

Natija boshlang'ich bo'linishga bog'liq, shuning uchun algoritm bir necha marta ishga tushiriladi va eng yaxshi natija tanlanadi.

```
Markaz:            (x lar yig'indisi / n,  y lar yig'indisi / n)
Masofa (Evklid):   d = √((x1 − x2)² + (y1 − y2)²)
```

### To'liq ishlangan misol (K = 2) — slayddagi

![K-means qadamlari](figures/f07_kmeans.svg)

Nuqtalar: (1,1), (2,1), (1,2), (5,5), (6,5), (5,6), (7,7)

**0-qadam: tasodifiy bo'linish**
```
Class A = {(1,1), (1,2), (5,5)}
Class B = {(2,1), (6,5), (5,6), (7,7)}
```
**1-qadam: markazlar**
```
Markaz A = ((1+1+5)/3, (1+2+5)/3)       = (7/3, 8/3)   ≈ (2.33, 2.67)
Markaz B = ((2+6+5+7)/4, (1+5+6+7)/4)   = (20/4, 19/4) = (5, 4.75)
```
Diqqat: tasodifiy bo'linish yomon. A ning markazi ikki guruh o'rtasida qolgan.

**2-qadam: har bir nuqtani eng yaqin markazga biriktirish**
```
Nuqta    A (2.33, 2.67) gacha                    B (5, 4.75) gacha               Klass
(1,1)    √(1.33² + 1.67²) = √(1.78+2.78) = 2.13  √(4² + 3.75²)  = 5.48           A
(2,1)    √(0.33² + 1.67²) = 1.70                 √(3² + 3.75²)  = 4.80           A
(1,2)    √(1.33² + 0.67²) = 1.49                 √(4² + 2.75²)  = 4.85           A
(5,5)    √(2.67² + 2.33²) = 3.54                 √(0² + 0.25²)  = 0.25           B
(6,5)    4.35                                    √(1² + 0.25²)  = 1.03           B
(5,6)    4.27                                    √(0² + 1.25²)  = 1.25           B
(7,7)    6.37                                    √(2² + 2.25²)  = 3.01           B
```
Yangi bo'linish: A = {(1,1), (2,1), (1,2)}, B = {(5,5), (6,5), (5,6), (7,7)}

**3-qadam: markazlarni yangilash**
```
Markaz A = ((1+2+1)/3, (1+1+2)/3)       = (4/3, 4/3)   ≈ (1.33, 1.33)
Markaz B = ((5+6+5+7)/4, (5+5+6+7)/4)   = (23/4, 23/4) = (5.75, 5.75)
```
**4-qadam: yana biriktirish**
```
(1,1)  A: 0.47   B: 6.72   → A        (5,5)  A: 5.19   B: 1.06   → B
(2,1)  A: 0.75   B: 6.05   → A        (6,5)  A: 5.93   B: 0.79   → B
(1,2)  A: 0.75   B: 6.05   → A        (5,6)  A: 5.93   B: 0.79   → B
                                      (7,7)  A: 8.01   B: 1.77   → B
```
Hech narsa o'zgarmadi → **STOP**.
**Yakuniy natija:** A = {(1,1),(2,1),(1,2)}, markaz (4/3, 4/3); B = {(5,5),(6,5),(5,6),(7,7)}, markaz (23/4, 23/4).

> **Imtihon maslahati:** Taqqoslash uchun kvadrat ildiz olish shart emas, masofa kvadrati (d²) yetarli. Masalan (5,5) uchun: A gacha d² = 2.67² + 2.33² = 12.6, B gacha d² = 0.0625. B yaqinroq.

### K-means MapReduce'da
```
Map:
  kirish: bitta nuqta p; k ta markaz hamma Map'larga yuboriladi (broadcast)
  chiqish: <eng yaqin markaz c_i, (p, d)>     (d = c_i va p orasidagi masofa kvadrati)
Reduce:
  kirish:  <c_i, [(p,d)₁, ..., (p,d)ₙ]>
  chiqish: <c_i, (Σp)/n>    ← yangi markaz
           <"SSD", Σd>      ← xatolik yig'indisi (Sum of Squared Distances)
Markazlar o'zgarmay qolguncha takrorlanadi.
```
Markazlar soni kichik (k ta), shuning uchun ularni har bir Mapper'ga yuborish arzon. Nuqtalar esa milliardlab bo'lishi mumkin, ular joyidan qimirlamaydi.

### Silhouette Score (klasterlash sifati)
```
s = (n − i) / max(n, i)
n = eng yaqin BOSHQA klasterdagi nuqtalargacha o'rtacha masofa
i = O'Z klasteridagi boshqa nuqtalargacha o'rtacha masofa
```
s ning qiymati −1 va 1 orasida. 1 ga yaqin bo'lsa nuqta yaxshi klasterlangan, 0 atrofida bo'lsa chegarada turibdi, manfiy bo'lsa noto'g'ri klasterda.

![Silhouette misoli](figures/f08_silhouette.svg)

**(1,1) nuqta uchun:**
```
i: o'z klasteridagi (2,1) va (1,2) gacha
   d = 1 va 1                               → i = (1 + 1)/2 = 1.0
n: B klasteridagi nuqtalargacha
   (5,5): √(16+16) = 5.657    (6,5): √(25+16) = 6.403
   (5,6): √(16+25) = 6.403    (7,7): √(36+36) = 8.485
   n = (5.657 + 6.403 + 6.403 + 8.485)/4 = 6.737
s = (6.737 − 1.0) / max(6.737, 1.0) = 5.737 / 6.737 = 0.852
```
Barcha nuqtalarning o'rtacha s qiymati butun klasterlashning sifatini bildiradi. Uni turli k uchun hisoblab, eng yaxshi k ni tanlash mumkin.

> **Real hayotda:**
> - **Telekom:** mijozlarni qo'ng'iroq, SMS va internet hajmi bo'yicha segmentlarga ajratish ("ko'p internet, kam qo'ng'iroq" yoshlar, "ko'p qo'ng'iroq" biznes va h.k.) va har biriga mos tarif taklif qilish.
> - **Logistika:** buyurtmalar manzillarini klasterlab, har bir klaster markaziga ombor yoki yetkazib berish punktini qo'yish.
> - **Rasm siqish:** millionlab rangni k = 16 ta asosiy rangga klasterlab, fayl hajmini kamaytirish.

---

## 6. Data Mining turlari (3-hafta)

**Qanday ma'lumotlar ustida ishlaydi:** relyatsion va tranzaksion bazalar, data stream va sensor ma'lumotlari, vaqt qatorlari va ketma-ketliklar (DNK), graflar va ijtimoiy tarmoqlar, fazoviy (xarita) ma'lumotlar, World-Wide Web, multimedia.

| Funksiya | Savol | Misol |
|---|---|---|
| Assotsiatsiya | Nima nima bilan birga uchraydi? | Diaper → Beer [support 0.5%, confidence 75%] |
| Klassifikatsiya (supervised) | Bu obyekt qaysi sinfga tegishli? | Tranzaksiya firibgarlikmi yoki yo'q? |
| Klasterlash (unsupervised) | Qanday tabiiy guruhlar bor? | Mijoz segmentlari |
| Outlier tahlili | Nima g'ayrioddiy? | Odatdan tashqari katta to'lov |
| Graf/tarmoq tahlili | Kim kim bilan bog'langan? | PageRank, ijtimoiy tarmoq jamoalari |

- **Klassifikatsiya** usullari: decision tree, naive Bayes, SVM, neural network, logistic regression, rule-based. Qo'llanish: kredit kartasi firibgarligi, to'g'ridan-to'g'ri marketing, yulduzlarni, kasalliklarni, web sahifalarni sinflash.
- **Klasterlash** prinsipi: klaster ichidagi o'xshashlik maksimal, klasterlar orasidagi o'xshashlik minimal.
- **Outlier:** "birovning axlati — boshqaning xazinasi". Statistik tahlilda shovqin deb tashlab yuboriladigan narsa firibgarlikni aniqlashda eng qimmatli ma'lumot bo'ladi.
- **Korrelyatsiya ≠ sabab.** Ikki narsa birga uchrashi biri ikkinchisini keltirib chiqaradi degani emas.

---

## 7. Frequent Patterns va Apriori (3–4-hafta)

### G'oya
Supermarket kassasidagi har bir chek — tranzaksiya. Millionlab chekdan "qaysi mahsulotlar tez-tez birga sotib olinadi?" degan savolga javob topamiz. Masalan "non olganlarning 70% sut ham oladi".

### Asosiy tushunchalar
- **Itemset:** mahsulotlar to'plami. k-itemset = k ta elementli to'plam.
- **Absolute support (support count):** X nechta tranzaksiyada uchraydi.
- **Relative support (s):** X bor tranzaksiyalar ulushi.
- X **frequent**, agar support ≥ minsup.

**Assotsiatsiya qoidasi X → Y:**
```
support(X → Y)    = P(X ∪ Y)  = (X va Y ikkalasi bor tranzaksiyalar) / (jami)
confidence(X → Y) = P(Y | X)  = count(X ∪ Y) / count(X)
```
Support — qoida qanchalik ko'p uchraydi. Confidence — X sotib olinganda Y ham sotib olinish ehtimoli. Diqqat: `X ∪ Y` yozuvi "X va Y ning barcha elementlari birga" degani, "X yoki Y" emas.

### Ishlangan misol (slayddagi)
```
Tid  Mahsulotlar
10   Beer, Nuts, Diaper
20   Beer, Coffee, Diaper
30   Beer, Diaper, Eggs
40   Nuts, Eggs, Milk
50   Nuts, Coffee, Diaper, Eggs, Milk
```
minsup = 50%, minconf = 50%. Jami 5 ta tranzaksiya, demak support count ≥ 5 × 0.5 = 2.5, ya'ni **kamida 3**.

```
Beer: 10,20,30 = 3 ✓   Nuts: 10,40,50 = 3 ✓   Diaper: 10,20,30,50 = 4 ✓
Eggs: 30,40,50 = 3 ✓   Coffee: 20,50 = 2 ✗    Milk: 40,50 = 2 ✗
{Beer, Diaper}: 10,20,30 = 3 ✓   (qolgan juftliklar 3 dan kam)
```

![Beer va Diaper](figures/f11_venn.svg)

**Qoidalar:**
```
Beer → Diaper:  support = 3/5 = 60%,  confidence = 3/3 = 100%
Diaper → Beer:  support = 3/5 = 60%,  confidence = 3/4 = 75%
```
Rasmdan ko'rinadiki, pivo olgan 3 kishining hammasi taglik ham olgan (100%). Taglik olgan 4 kishidan esa 3 tasi pivo olgan (75%). Support ikkala yo'nalishda bir xil, confidence har xil, chunki maxrajda chap tomon turadi.

### Closed va Max patternlar
Muammo: 100 ta elementli itemsetning qism-to'plamlari soni
```
C(100,1) + C(100,2) + ... + C(100,100) = 2¹⁰⁰ − 1 ≈ 1.27 × 10³⁰
```
Hammasini saqlab bo'lmaydi, shuning uchun ixcham ko'rinish kerak.

- **Closed itemset:** X frequent va **bir xil support'li** super-to'plami yo'q.
- **Max-pattern:** X frequent va **hech qanday frequent** super-to'plami yo'q.

**Mashq:** DB = {⟨a1, …, a100⟩, ⟨a1, …, a50⟩}, min_sup = 1
- ⟨a1..a50⟩ ikkala tranzaksiyada bor → support = 2
- ⟨a1..a100⟩ faqat birinchisida → support = 1

**Closed:** ⟨a1..a100⟩: 1 va ⟨a1..a50⟩: 2. ⟨a1..a50⟩ yopiq, chunki uning super-to'plamlari support'i 1 ≠ 2. ⟨a1..a49⟩ yopiq emas: uning super-to'plami ⟨a1..a50⟩ ning support'i ham 2.
**Max-pattern:** faqat ⟨a1..a100⟩: 1, chunki ⟨a1..a50⟩ ning frequent super-to'plami bor.

Closed to'plamlardan barcha frequent itemsetlar va ularning support'ini qayta tiklash mumkin. Max-pattern'lardan esa faqat qaysi to'plamlar frequent ekanini bilish mumkin, aniq support'ni emas.

### Downward closure xossasi — Apriori'ning kaliti
**Frequent itemsetning har qanday qism-to'plami ham frequent.** {beer, diaper, nuts} bo'lgan har bir chekda {beer, diaper} ham bor. Demak {beer, diaper} ning soni kamida shuncha.

Teskarisi (pruning): **biror itemset frequent bo'lmasa, uning super-to'plamlarini tekshirish shart emas.** Masalan D faqat 1 marta uchrasa, {A, D} yoki {B, C, D} ham 1 martadan ko'p uchramaydi.

### Apriori algoritmi
```
L1 = frequent 1-itemsetlar
k = 1 dan boshlab, Lk bo'sh bo'lmaguncha:
    C(k+1) = Lk dan nomzodlar (self-join + pruning)
    bazani skanerlab, C(k+1) dagi har bir nomzodni sanash
    L(k+1) = support ≥ min_sup bo'lgan nomzodlar
Natija = barcha Lk larning birlashmasi
```
`Ck` — k o'lchamli nomzodlar, `Lk` — k o'lchamli frequent itemsetlar.

### Nomzod yaratish: self-join + pruning
L3 = {abc, abd, acd, ace, bcd}

**1. Self-join:** birinchi k−1 ta elementi bir xil juftliklar birlashtiriladi.
- abc + abd → **abcd** (ab umumiy)
- acd + ace → **acde** (ac umumiy)

**2. Pruning:** nomzodning barcha 3-elementli qism-to'plamlari L3 da bo'lishi shart.
- abcd: abc ✓, abd ✓, acd ✓, bcd ✓ → qoladi
- acde: acd ✓, ace ✓, **ade ✗**, cde ✗ → o'chiriladi

**C4 = {abcd}**

### Apriori 1-misol (slayddagi), Sup_min = 2
```
Tid  Items
10   A, C, D
20   B, C, E
30   A, B, C, E
40   B, E
```

![Apriori itemset panjarasi](figures/f10_apriori_lattice.svg)

Rasmda har bir mumkin bo'lgan to'plam ko'rsatilgan. To'q ko'k — frequent. Och to'q sariq — sanaldi, lekin kam chiqdi. Nuqtali — Apriori uni umuman sanamadi, chunki uning qism-to'plamlaridan biri kam (D yoki AB, AE).

**1-skan → C1:**
```
{A}: 10,30 = 2 ✓   {B}: 20,30,40 = 3 ✓   {C}: 10,20,30 = 3 ✓
{D}: 10    = 1 ✗   {E}: 20,30,40 = 3 ✓
```
L1 = {A}, {B}, {C}, {E}

**C2:** L1 dan C(4,2) = 6 ta juftlik. **2-skan:**
```
{A,B}: 30 = 1 ✗         {A,C}: 10,30 = 2 ✓       {A,E}: 30 = 1 ✗
{B,C}: 20,30 = 2 ✓      {B,E}: 20,30,40 = 3 ✓    {C,E}: 20,30 = 2 ✓
```
L2 = {A,C}, {B,C}, {B,E}, {C,E}

**C3:** self-join: {B,C} + {B,E} → {B,C,E}. Tekshiruv: {B,C} ✓, {B,E} ✓, {C,E} ✓ → qoladi. {A,C} ning A bilan boshlanadigan juftligi yo'q.
**3-skan:** {B,C,E}: 20, 30 = **2** ✓ → L3 = {B,C,E}

C4 yaratib bo'lmaydi → **tugadi**. Jami frequent itemsetlar: 4 + 4 + 1 = **9 ta**.

### Apriori 2-misol (AllElectronics), Sup_min = 2
```
T100: I1, I2, I5        T600: I2, I3
T200: I2, I4            T700: I1, I3
T300: I2, I3            T800: I1, I2, I3, I5
T400: I1, I2, I4        T900: I1, I2, I3
T500: I1, I3
```
**C1 = L1** (hammasi ≥ 2):
```
I1: T100,T400,T500,T700,T800,T900        = 6
I2: T100,T200,T300,T400,T600,T800,T900   = 7
I3: T300,T500,T600,T700,T800,T900        = 6
I4: T200,T400                            = 2
I5: T100,T800                            = 2
```
**C2:** C(5,2) = 10 ta juftlik:
```
{I1,I2}: T100,T400,T800,T900 = 4 ✓     {I2,I4}: T200,T400 = 2 ✓
{I1,I3}: T500,T700,T800,T900 = 4 ✓     {I2,I5}: T100,T800 = 2 ✓
{I1,I4}: T400                = 1 ✗     {I3,I4}: —         = 0 ✗
{I1,I5}: T100,T800           = 2 ✓     {I3,I5}: T800      = 1 ✗
{I2,I3}: T300,T600,T800,T900 = 4 ✓     {I4,I5}: —         = 0 ✗
```
L2 = {I1,I2}, {I1,I3}, {I1,I5}, {I2,I3}, {I2,I4}, {I2,I5}

**C3 (self-join + pruning):**
```
{I1,I2,I3}: {I1,I2}✓ {I1,I3}✓ {I2,I3}✓  → qoladi
{I1,I2,I5}: {I1,I2}✓ {I1,I5}✓ {I2,I5}✓  → qoladi
{I1,I3,I5}: {I3,I5}✗                   → o'chadi
{I2,I3,I4}: {I3,I4}✗                   → o'chadi
{I2,I3,I5}: {I3,I5}✗                   → o'chadi
{I2,I4,I5}: {I4,I5}✗                   → o'chadi
```
**3-skan:** {I1,I2,I3}: T800, T900 = 2 ✓; {I1,I2,I5}: T100, T800 = 2 ✓
**C4:** {I1,I2,I3,I5} — {I2,I3,I5} L3 da yo'q → o'chadi. Tugadi.

![Apriori pruning samarasi](figures/f09_apriori_funnel.svg)

Grafikda kulrang ustunlar — 5 ta mahsulotdan tuzish mumkin bo'lgan barcha to'plamlar (jami 31 ta). Apriori ulardan faqat 17 tasini sanadi. 3-itemsetlarda 10 ta o'rniga faqat 2 ta nomzod qoldi. Real do'konda 10 000 mahsulot bo'lsa, bu farq milliardlab hisobni tejaydi.

**"Questions to ask" savollariga javoblar:**
```
Tranzaksiyalar soni           : 9
Minimum support               : 2 (≈ 22%)
Jami mahsulotlar soni         : 5
Frequent 1-itemsetlar         : 5
Frequent 2-itemsetlar         : 6
Eng uzun frequent itemset     : 3 ta elementli ({I1,I2,I3} va {I1,I2,I5})
Jami frequent itemsetlar      : 5 + 6 + 2 = 13
```

**{I1, I2, I5} dan qoidalar** (sup({I1,I2,I5}) = 2):
```
I1 ∧ I2 → I5 :  2 / sup{I1,I2}=4  = 50%
I1 ∧ I5 → I2 :  2 / sup{I1,I5}=2  = 100%
I2 ∧ I5 → I1 :  2 / sup{I2,I5}=2  = 100%
I1 → I2 ∧ I5 :  2 / sup{I1}=6     = 33%
I2 → I1 ∧ I5 :  2 / sup{I2}=7     = 29%
I5 → I1 ∧ I2 :  2 / sup{I5}=2     = 100%
```
minconf = 70% bo'lsa, 100% li 3 ta qoida qoladi.

Murakkablik haqida: do'konda 10⁴ xil mahsulot bo'lsa, bitta mahsulotni tanlash ehtimoli 10⁻⁴, ma'lum 10 talik to'plamni tanlash ehtimoli ~10⁻⁴⁰. Ya'ni uzun to'plamlar juda kam uchraydi, lekin minsup past bo'lsa frequent itemsetlar soni eksponensial o'sishi mumkin.

### Apriori'ni MapReduce bilan parallel qilish
1. **Frequent 1-itemsetlar:** combine bilan Word Count bilan bir xil.
2. **Nomzod yaratish (self-join + pruning):**
   - Map: frequent k-itemsetlar hamma Map'larga yuboriladi (broadcast). Har bir k-itemset ular bilan self-join qilinadi → `<(k+1)-itemset, 1>`
   - Reduce: broadcast qilingan k-itemsetlar asosida pruning → `<nomzod (k+1)-itemset, 1>`
3. **Frequent (k+1)-itemsetlarni topish:**
   - Map: har bir Map bazaning bir qismini o'qiydi → `<(k+1)-itemset, shu qismdagi soni>`
   - Reduce: sonlarni qo'shadi → `<(k+1)-itemset, jami>`, so'ng min_sup bilan solishtiriladi.

> **Real hayotda:**
> - **Supermarketlar:** birga olinadigan mahsulotlarni yonma-yon yoki ataylab uzoqroq qo'yish (xaridor yo'lda boshqa narsalarni ham ko'rishi uchun), "2 ta olsang chegirma" aksiyalarini tuzish.
> - **"Pivo va taglik" hikoyasi** ma'ruzalarda mashhur misol, lekin uning aniq manbasi noma'lum va ko'proq afsona deb hisoblanadi. G'oyani tushuntirish uchun qulay.
> - **Onlayn do'konlar:** "Savatingizga yana qo'shing" tavsiyalari.
> - **Web log (click stream) tahlili:** "A sahifani ko'rganlar keyin B ga o'tadi" — sayt navigatsiyasini yaxshilash.
> - **Tibbiyot:** qaysi simptomlar yoki dorilar birga uchrashini topish (masalan, dorilarning nojo'ya o'zaro ta'sirini qidirish).

---

## 8. Klassifikatsiya asoslari (4–5-hafta)

### G'oya
Shifokor minglab bemorning tarixini ko'rib tajriba orttiradi, keyin yangi bemorga qarab tashxis qo'yadi. Klassifikatsiya modeli ham shunday: **yorlig'i ma'lum** misollardan o'rganadi, keyin yangi obyektning sinfini bashorat qiladi.

| | Supervised (klassifikatsiya) | Unsupervised (klasterlash) |
|---|---|---|
| Yorliq bormi? | Ha (har bir misolning to'g'ri javobi ma'lum) | Yo'q |
| Maqsad | Yangi obyekt sinfini bashorat qilish | Tabiiy guruhlarni topish |
| Misol | Xat spam yoki spam emas? | Mijozlar qanday guruhlarga bo'linadi? |

- **Klassifikatsiya:** diskret sinf (ha/yo'q, saraton/xavfsiz).
- **Numeric prediction:** uzluksiz son (uy narxi, harorat).

### Ikki bosqichli jarayon
1. **Model qurish:** training set → algoritm → model (qoidalar, daraxt yoki formula).
2. **Modelni ishlatish:** avval test set'da aniqlik baholanadi, yetarli bo'lsa yangi ma'lumotga qo'llanadi.

Test set training set'dan **mustaqil** bo'lishi shart. Aks holda model "javoblarni yodlab olgan" bo'ladi (overfitting). Bu imtihon savollarini oldindan ko'rib, 100 ball olishga o'xshaydi: bilimni ko'rsatmaydi. Model tanlash uchun ishlatilgan test set **validation set** deyiladi.

**Slayddagi misol:** model = `IF rank = 'professor' OR years > 6 THEN tenured = 'yes'`
```
Tom      Assistant Prof  2  → bashorat: no   haqiqiy: no   ✓
Merlisa  Associate Prof  7  → bashorat: yes  haqiqiy: no   ✗ (7 > 6)
George   Professor       5  → bashorat: yes  haqiqiy: yes  ✓
Joseph   Assistant Prof  7  → bashorat: yes  haqiqiy: yes  ✓
Aniqlik = 3/4 = 75%
```
**Jeff (Professor, 4):** rank = professor → **tenured = yes**.

---

## 9. Decision Tree va Information Gain (5-hafta)

### G'oya
"20 ta savol" o'yinini eslang: eng yaxshi birinchi savol variantlarni eng ko'p qisqartiradigan savol ("Bu tirik mavjudotmi?"). Decision tree ham har qadamda **eng ko'p ma'lumot beradigan** savolni tanlaydi. "Qancha ma'lumot berdi" degan narsani entropiya va information gain o'lchaydi.

### Algoritm (ID3 / C4.5)
- Yuqoridan pastga, rekursiv, "bo'lib tashla va hukmronlik qil" (divide-and-conquer) usulida. Greedy: har qadamda hozir eng yaxshisini tanlaydi.
- Boshida barcha misollar ildizda turadi.
- Har qadamda **information gain eng katta** atribut tanlanadi.

**To'xtash shartlari:**
1. Tugundagi barcha misollar bir sinfga tegishli → barg.
2. Atributlar tugadi → ko'pchilik ovozi (majority voting).
3. Misol qolmadi → ota-tugunning ko'pchilik sinfi.

### Entropiya — "aralashlik" o'lchovi
```
Info(D) = − Σ pᵢ · log₂(pᵢ)
```
Agar xaltada 10 ta qizil shar bo'lsa, qaysi shar chiqishi aniq, entropiya 0. 5 qizil va 5 ko'k bo'lsa, noaniqlik maksimal, entropiya 1 bit. Qoida: `0 · log₂0 = 0`.

![Entropiya egri chizig'i](figures/f12_entropy.svg)

```
Info_A(D) = Σ (|Dⱼ| / |D|) · Info(Dⱼ)     ← A bo'yicha bo'lgandan keyingi o'rtacha entropiya
Gain(A)   = Info(D) − Info_A(D)            ← A tufayli noaniqlik qancha kamaydi
```

### To'liq ishlangan misol: buys_computer (14 ta yozuv)
```
RID age     income  student credit     class
1   youth   high    no      fair       no
2   youth   high    no      excellent  no
3   middle  high    no      fair       yes
4   senior  medium  no      fair       yes
5   senior  low     yes     fair       yes
6   senior  low     yes     excellent  no
7   middle  low     yes     excellent  yes
8   youth   medium  no      fair       no
9   youth   low     yes     fair       yes
10  senior  medium  yes     fair       yes
11  youth   medium  yes     excellent  yes
12  middle  medium  no      excellent  yes
13  middle  high    yes     fair       yes
14  senior  medium  no      excellent  no
```
Jami: **yes = 9, no = 5**

**1-qadam: Info(D)**
```
Info(D) = −(9/14)·log₂(9/14) − (5/14)·log₂(5/14)
        = −0.643·(−0.637) − 0.357·(−1.485)
        = 0.410 + 0.530 = 0.940 bit
```
**2-qadam: age**
```
youth : 5 ta (yes 2, no 3) → Info = −(2/5)log₂(2/5) − (3/5)log₂(3/5)
                                  = 0.4·1.322 + 0.6·0.737 = 0.529 + 0.442 = 0.971
middle: 4 ta (yes 4, no 0) → Info = 0   (hammasi yes)
senior: 5 ta (yes 3, no 2) → Info = 0.971 (youth bilan simmetrik)
Info_age(D) = (5/14)·0.971 + (4/14)·0 + (5/14)·0.971 = 0.347 + 0 + 0.347 = 0.694
Gain(age) = 0.940 − 0.694 = 0.246 bit
```
**3-qadam: income**
```
high  : 4 ta (yes 2, no 2) → Info = 1.000
low   : 4 ta (yes 3, no 1) → Info = 0.75·0.415 + 0.25·2 = 0.811
medium: 6 ta (yes 4, no 2) → Info = 0.667·0.585 + 0.333·1.585 = 0.918
Info_income(D) = (4/14)·1 + (4/14)·0.811 + (6/14)·0.918 = 0.286 + 0.232 + 0.393 = 0.911
Gain(income) = 0.940 − 0.911 = 0.029 bit
```
**4-qadam: student**
```
yes: 7 ta (yes 6, no 1) → Info = 0.857·0.222 + 0.143·2.807 = 0.191 + 0.401 = 0.592
no : 7 ta (yes 3, no 4) → Info = 0.429·1.222 + 0.571·0.807 = 0.524 + 0.461 = 0.985
Info_student(D) = 0.5·0.592 + 0.5·0.985 = 0.788
Gain(student) = 0.940 − 0.788 = 0.151 bit
```
**5-qadam: credit_rating**
```
fair     : 8 ta (yes 6, no 2) → Info = 0.811
excellent: 6 ta (yes 3, no 3) → Info = 1.000
Info_credit(D) = (8/14)·0.811 + (6/14)·1 = 0.464 + 0.429 = 0.892
Gain(credit) = 0.940 − 0.892 = 0.048 bit
```

![Information Gain va age bo'linishi](figures/f13_gain.svg)

age eng katta gain beradi, chunki u middle_aged guruhini butunlay "tozalaydi" (4 tasi ham yes). Ildiz = **age**.

**6-qadam: keyingi daraja**
- **middle_aged:** hammasi yes → barg "yes".
- **youth (2 yes, 3 no, Info = 0.971):** student bo'yicha bo'lsak, student = yes → 2 ta (hammasi yes), student = no → 3 ta (hammasi no). Info_student = 0 → **Gain = 0.971** (maksimum). income → 0.571, credit → 0.020. Demak **student** tanlanadi.
- **senior (3 yes, 2 no):** credit bo'yicha: fair → 3 ta (hammasi yes), excellent → 2 ta (hammasi no). **Gain = 0.971**. Demak **credit_rating** tanlanadi.

![Yakuniy qaror daraxti](figures/f14_tree.svg)

**Yangi mijozni sinflash:** youth, medium income, student = yes, fair → daraxt bo'yicha: age = youth → student = yes → **buys_computer = yes**.

### Imtihondagi log₂ jadvali bilan hisoblash
Imtihonda log₂n jadvali beriladi (log₂3 = 1.6, log₂5 = 2.3, log₂7 = 2.8, log₂9 = 3.2, log₂14 = 3.8...). Asosiy hiyla: **log₂(a/b) = log₂a − log₂b**
```
log₂(9/14) = 3.2 − 3.8 = −0.6        log₂(5/14) = 2.3 − 3.8 = −1.5
Info(D) ≈ (9/14)·0.6 + (5/14)·1.5 = 0.386 + 0.536 = 0.92   (aniq qiymat 0.940)

log₂(2/5) = 1 − 2.3 = −1.3           log₂(3/5) = 1.6 − 2.3 = −0.7
Info ≈ 0.4·1.3 + 0.6·0.7 = 0.52 + 0.42 = 0.94                (aniq qiymat 0.971)
```
Jadval yaxlitlangani uchun natija biroz farq qiladi, lekin atributlar tartibi o'zgarmaydi.

> **Real hayotda:**
> - **Bank krediti:** "daromad > X? → kredit tarixi yaxshimi? → qarz yuklamasi < 40%?" Daraxt nima uchun rad etilganini tushuntira oladi, bu esa qonuniy talab bo'lishi mumkin.
> - **Telekom churn (mijoz ketishi):** ma'ruzada "Churn Management" eslatilgan. "Shartnoma tugashiga 1 oy qoldi → oxirgi oyda shikoyat qilgan → ketish ehtimoli yuqori" kabi qoidalar topiladi va bunday mijozga oldindan chegirma taklif qilinadi.
> - **Tez tibbiy yordam (triage):** bemorlarni shoshilinchlik darajasiga ajratish uchun oddiy savollar ketma-ketligi.

---

## 10. Modelni baholash (5–7-hafta)

### Aniqlikni baholash usullari
- **Holdout:** ma'lumot 2/3 training va 1/3 test qismga bo'linadi.
- **Random subsampling:** holdout k marta takrorlanadi, aniqliklar o'rtachasi olinadi.
- **k-fold Cross-validation (odatda k = 10):** ma'lumot k ta teng qismga bo'linadi. i-iteratsiyada Dᵢ test, qolganlari training. Natija k ta aniqlik o'rtachasi. Har bir yozuv aynan bir marta test'da qatnashadi.
  Misol: 1000 ta yozuv, 10-fold → har safar 100 ta test, 900 ta training, jami 10 marta.

### Confusion Matrix
```
                  Bashorat: C (yes)    Bashorat: ¬C (no)
Haqiqiy C (yes)   TP                   FN                  P  = TP + FN
Haqiqiy ¬C (no)   FP                   TN                  N  = FP + TN
                  P' = TP + FP         N' = FN + TN        All
```
Nomlarni eslab qolish: ikkinchi so'z (Positive/Negative) — model nima dedi. Birinchi so'z (True/False) — model to'g'ri aytdimi.
- **FP (False Positive)** — "yolg'on bong": sog'lom odamga "kasalsiz" deyildi.
- **FN (False Negative)** — "o'tkazib yuborilgan": kasal odamga "sog'lomsiz" deyildi.

### Formulalar
```
Accuracy    = (TP + TN) / All
Error rate  = (FP + FN) / All = 1 − Accuracy
Sensitivity = Recall = TP / P   (haqiqiy musbatlarning qanchasi topildi)
Specificity = TN / N            (haqiqiy manfiylarning qanchasi topildi)
Precision   = TP / (TP + FP)    ("yes" degan bashoratlarning qanchasi to'g'ri)
F1          = 2 · Precision · Recall / (Precision + Recall)
```

### Ishlangan misol (slayddagi)

![Confusion matrix](figures/f15_confusion.svg)

TP = 6954, FN = 46, FP = 412, TN = 2588, P = 7000, N = 3000, All = 10000.
```
Accuracy    = (6954 + 2588) / 10000  = 9542/10000 = 95.42%
Error rate  = (412 + 46) / 10000     = 458/10000  = 4.58%
Sensitivity = 6954 / 7000            = 99.34%
Specificity = 2588 / 3000            = 86.27%
Precision   = 6954 / (6954 + 412)    = 6954/7366  = 94.41%
Recall      = 6954 / 7000            = 99.34%
F1          = 2·0.9441·0.9934 / (0.9441 + 0.9934) = 1.8758 / 1.9375 = 0.968
```

![Baholash metrikalari](figures/f16_metrics.svg)

Talqin: model kompyuter sotib oladiganlarni deyarli hammasini topadi (99.3%). Lekin sotib olmaydiganlarning 13.7% ini ham "oladi" deb xato belgilaydi (412 ta FP).

### Precision va Recall farqi

![Precision va Recall](figures/f24_prec_recall.svg)

**Class imbalance muammosi:** 10 000 tranzaksiyadan 10 tasi firibgarlik bo'lsin. Model hammasiga "firibgarlik emas" desa, accuracy = 99.9%, lekin bitta ham firibgarlikni topmagan (Sensitivity = 0). Shuning uchun nomutanosib ma'lumotda accuracy'ga emas, sensitivity, precision, recall va F1 ga qaraladi. Precision va Recall odatda teskari bog'liq: biri oshsa, ikkinchisi kamayadi.

> **Real hayotda:**
> - **Tibbiy test (masalan, COVID testi):** yuqori **sensitivity** kerak, chunki kasalni o'tkazib yuborish (FN) xavfli. Bir oz FP bo'lsa, odam qayta tekshiriladi.
> - **Spam filtri:** yuqori **precision** kerak, chunki muhim xatni spamga tashlash (FP) bir nechta spamni o'tkazib yuborishdan yomonroq.
> - **Bank firibgarligi:** ma'lumot juda nomutanosib (firibgarlik 0.1% dan kam). Shuning uchun recall va precision birga kuzatiladi.

---

## 11. Ensemble usullar: Bagging, Boosting, AdaBoost (6–7-hafta)

### G'oya
"Bitta aqlli odamdan ko'ra ko'p o'rtacha odamning jamoaviy fikri ko'pincha aniqroq." Har bir model o'z xatosiga ega, lekin xatolar har xil bo'lsa, ovoz berishda ular bir-birini yo'qotadi.

![Bagging va Boosting](figures/f17_bag_boost.svg)

### Bagging (Bootstrap Aggregation)
Analogiya: bir nechta shifokorning ko'pchilik ovozi bilan tashxis qo'yish.
```
for i = 1 .. k:
    D dan QAYTARISH BILAN (with replacement) d ta yozuv olinadi → Dᵢ (bootstrap)
    Dᵢ dan Mᵢ model o'qitiladi
Klassifikatsiya: har bir Mᵢ ovoz beradi, eng ko'p ovoz olgan sinf tanlanadi
Bashorat (son): har bir model bashoratining o'rtachasi
```
Qaytarish bilan tanlangani uchun bitta yozuv bir necha marta tushishi, boshqasi umuman tushmasligi mumkin. O'rtacha har bir bootstrap'ga asl yozuvlarning taxminan 63% i tushadi. Shuning uchun modellar bir-biridan farq qiladi. Bagging odatda bitta modeldan yaxshiroq va shovqinga chidamliroq.

### Boosting
Analogiya: shifokorlar ketma-ket ishlaydi. Har bir keyingi shifokor oldingisi xato qilgan murakkab holatlarga ko'proq e'tibor beradi. Yakunda tajribaliroq (aniqroq) shifokorning ovozi og'irroq hisoblanadi.
- Har bir yozuvga og'irlik beriladi.
- Mᵢ dan keyin, u **xato qilgan** yozuvlar og'irligi oshadi, shunda Mᵢ₊₁ ularga ko'proq e'tibor beradi.
- Yakuniy ovozda har bir modelning ovozi uning aniqligiga qarab og'irlanadi.
- Bagging bilan solishtirganda: aniqlik odatda yuqoriroq, lekin xato yozuvlarga **overfitting** xavfi bor.

### AdaBoost algoritmi
```
(1)  har bir yozuv og'irligi = 1/d
(2)  for i = 1 .. k:
(3)      og'irliklarga qarab D dan qaytarish bilan Dᵢ tanlanadi
(4)      Dᵢ dan Mᵢ model o'qitiladi
(5)      error(Mᵢ) hisoblanadi
(6-7)    agar error(Mᵢ) > 0.5 bo'lsa → 3-qadamga qaytib, qayta urinish
(9-10)   Dᵢ dagi TO'G'RI klassifikatsiya qilingan har bir yozuv og'irligi
         error/(1 − error) ga ko'paytiriladi
(11)     barcha og'irliklar normallashtiriladi (yig'indisi 1 bo'lishi uchun)
```
```
error(Mᵢ) = Σ wⱼ · err(Xⱼ)     err(Xⱼ) = 1 agar xato bo'lsa, 0 agar to'g'ri bo'lsa
Mᵢ ning ovoz og'irligi = log( (1 − error(Mᵢ)) / error(Mᵢ) )
```
error < 0.5 bo'lgani uchun error/(1 − error) < 1. To'g'ri yozuvlar og'irligi **kamayadi**, normallashtirishdan keyin esa xato yozuvlarning ulushi **oshadi**. error > 0.5 bo'lgan model tanga tashlashdan ham yomon, shuning uchun u tashlab yuboriladi.

Ovoz og'irligi qanday ishlaydi: error = 0.1 → log(9) = 2.20 (kuchli ovoz). error = 0.4 → log(1.5) = 0.41 (zaif ovoz). error = 0.5 → log(1) = 0 (ovozi hisobga olinmaydi). Hammasi natural log bilan.

**Ensemble bilan klassifikatsiya:**
```
har bir sinf og'irligi = 0
for i = 1..k:
    wᵢ = log((1 − error(Mᵢ)) / error(Mᵢ))
    c = Mᵢ(X)               ← Mᵢ ning bashorati
    wᵢ ni c sinf og'irligiga qo'shish
eng katta og'irlikli sinf qaytariladi
```

### AdaBoost imtihon masalasi — to'liq yechim
**Shart:** d = 5, boshlang'ich og'irliklar 1/5 = **0.2**.
D1 uchun tasodifiy tanlov: **(X3, X3, X2, X1, X2)**.
M1 X1 va X2 ni to'g'ri, X3 ni noto'g'ri klassifikatsiya qildi.

**(a) error(M1)**
D1 da X3 **ikki marta** bor va ikkalasi ham xato:
```
error(M1) = w(X3) + w(X3) = 0.2 + 0.2 = 0.4
```
X3 ni faqat bir marta hisoblasangiz error = 0.2 chiqadi. Error D1 ning har bir elementi bo'yicha hisoblanadi, shuning uchun takrorlangan nusxa ham qo'shiladi va 0.4 to'g'ri javob bo'lishi ehtimoli kattaroq. Imtihonda qaysi talqinni ishlatganingizni yozib qo'ying. 0.4 < 0.5 → model qabul qilinadi.

**(b) Normallashtirishdan oldingi og'irliklar**
```
error / (1 − error) = 0.4 / 0.6 = 2/3 ≈ 0.667
w(X1) = 0.2 × 2/3 = 0.1333      (to'g'ri)
w(X2) = 0.2 × 2/3 = 0.1333      (to'g'ri)
w(X3) = 0.2                     (xato, o'zgarmaydi)
w(X4) = 0.2                     (D1 da yo'q, o'zgarmaydi)
w(X5) = 0.2                     (D1 da yo'q, o'zgarmaydi)
```
**(c) Yig'indilar va normallashtirish**
```
Eski og'irliklar yig'indisi  = 0.2 × 5 = 1.0
Yangi og'irliklar yig'indisi = 0.1333 + 0.1333 + 0.2 + 0.2 + 0.2 = 0.8667
Har birini 0.8667 ga bo'lamiz:
w(X1) = 0.1333 / 0.8667 = 0.154   (aniq: 2/13)
w(X2) = 0.154                     (2/13)
w(X3) = 0.2 / 0.8667    = 0.231   (3/13)
w(X4) = 0.231                     (3/13)
w(X5) = 0.231                     (3/13)
Tekshirish: 2/13 + 2/13 + 3/13 + 3/13 + 3/13 = 13/13 = 1 ✓
```

![AdaBoost og'irliklari](figures/f18_adaboost.svg)

**M1 ning ovoz og'irligi:** log((1 − 0.4)/0.4) = log(1.5) = **0.405** (natural log) yoki 0.176 (log₁₀).

(error = 0.2 talqinida: koeffitsient 0.25, X1 = X2 = 0.05; yig'indi 0.7; normallashgandan keyin X1 = X2 = 0.071, X3 = X4 = X5 = 0.286.)

> **Real hayotda:**
> - **Random Forest** = bagging + decision tree'lar (har bir daraxt ma'lumotning tasodifiy qismida va tasodifiy atributlarda o'qitiladi). Bugun eng ko'p ishlatiladigan klassik modellardan biri: bank skoringi, kasallik xavfini baholash. Microsoft Kinect inson tanasi qismlarini aniqlashda random forest ishlatgan.
> - **AdaBoost** — Viola–Jones yuz aniqlash algoritmining (2001) asosi. Raqamli kameralardagi yuz atrofidagi kvadrat ramka shu g'oyadan kelib chiqqan: minglab oddiy "zaif" klassifikatorlar kuchli bittasiga birlashtiriladi.
> - **Gradient Boosting (XGBoost, LightGBM)** — boosting'ning zamonaviy varianti. Jadval ko'rinishidagi ma'lumotlar bo'yicha musobaqalarda eng ko'p g'olib bo'ladigan usullardan biri.

---

## 12. Neyron tarmoqlar, Least Squares, Gradient Descent (9-hafta)

### Paradigma o'zgarishi
- **Eski usul:** kompyuterga nima qilishni aniq aytamiz.
- **Yangi usul:** kompyuter ma'lumotdan o'zi o'rganadi.

Qo'lda yozilgan "9" ni tanish qoidasini yozib ko'ring: "tepada halqa, pastda o'ngda vertikal chiziq". Lekin halqa ochiq bo'lsa-chi? Chiziq qiya bo'lsa-chi? Har bir odam boshqacha yozadi. Qoidalarni qo'lda yozish deyarli imkonsiz. Lekin 60 000 ta misol ko'rsatsak, tarmoq qoidani o'zi topadi.

### Sigmoid neyron
```
z = w · x + b          (og'irliklar bilan yig'indi + bias)
σ(z) = 1 / (1 + e^(−z))
output = σ(w · x + b)
```
Og'irlik w — kirish qanchalik muhim. Bias b — neyron qanchalik oson "yonadi". Sigmoid z ni 0 va 1 orasidagi songa aylantiradi.

![Sigmoid va uning hosilasi](figures/f19_sigmoid.svg)

Nima uchun step emas, sigmoid? Step funksiyada og'irlikni ozgina o'zgartirsak, chiqish yo o'zgarmaydi, yo 0 dan 1 ga sakraydi. Shuning uchun "qaysi tomonga ozgina siljitish kerak" degan savolga javob yo'q. Sigmoid silliq: kichik o'zgarish kichik ta'sir beradi, shuning uchun gradient descent ishlaydi.

**Foydali qiymatlar:**
```
σ(0)   = 0.5      σ(1)    = 0.731    σ(−1)   = 0.269
σ(2)   = 0.881    σ(−2)   = 0.119    σ(0.5)  = 0.622
σ(1.5) = 0.818    σ(−0.7) = 0.332    σ(−1.7) = 0.154
Xossa: σ(−z) = 1 − σ(z)
```
**Hosilasi (eng muhim formula):**
```
σ'(z) = e^(−z) / (1 + e^(−z))² = σ(z) · (1 − σ(z))
```
Hosila z = 0 da maksimal (0.25). |z| katta bo'lsa hosila deyarli 0, neyron "to'yingan" va sekin o'rganadi.

### MNIST va tarmoq
- 28 × 28 kulrang rasm → **784** ta kirish neyroni (har bir piksel — bitta kirish).
- 60 000 training va 10 000 test rasm (training'ni 250 kishi, test'ni boshqa 250 kishi yozgan — model yangi qo'lyozmada tekshiriladi).
- Tarmoq: 784 kirish → 15 yashirin → 10 chiqish (0–9 raqamlari).
- "6" raqami uchun kerakli chiqish: y(x) = (0,0,0,0,0,0,1,0,0,0)ᵀ

> **Real hayotda:** 1990-yillarda AQShda Yann LeCun jamoasining neyron tarmog'i (LeNet) bank cheklaridagi qo'lyozma raqamlarni o'qishda amalda ishlatilgan. Bugun xuddi shu prinsip (ko'proq qatlam bilan) yuzni tanish, ovozli yordamchilar, mashina tarjimasi va ChatGPT kabi tizimlarning asosida turadi.

### Least Squares (Eng kichik kvadratlar) — imtihon masalasi
**G'oya:** nuqtalar orasidan shunday to'g'ri chiziq o'tkazish kerakki, nuqtalardan chiziqqacha vertikal masofalar (qoldiqlar) kvadratlarining yig'indisi minimal bo'lsin. Bu eng oddiy "o'rganish" — ma'lumotdan ikkita parametr (a, b) topiladi.

**Ma'lumot:** (1,2), (2,4), (3,5), (4,6). **Cost:** C = Σ (yᵢ − (a·xᵢ + b))²

**(a) Ikkita chiziqli tenglama.** Minimum nuqtada ikkala qisman hosila 0 ga teng:
```
∂C/∂a = Σ 2·(yᵢ − a·xᵢ − b)·(−xᵢ) = 0   →  a·Σxᵢ² + b·Σxᵢ = Σxᵢyᵢ
∂C/∂b = Σ 2·(yᵢ − a·xᵢ − b)·(−1)  = 0   →  a·Σxᵢ  + b·n   = Σyᵢ
```
Yig'indilar:
```
Σx  = 1 + 2 + 3 + 4         = 10        Σx² = 1 + 4 + 9 + 16            = 30
Σy  = 2 + 4 + 5 + 6         = 17        Σxy = 2 + 8 + 15 + 24           = 49
n   = 4
```
Tenglamalar:
```
30a + 10b = 49     ... (1)
10a +  4b = 17     ... (2)
```
**(b) Yechish.** (2) ni 3 ga ko'paytiramiz: 30a + 12b = 51. (1) ni undan ayiramiz: 2b = 2 → **b = 1**. (2) ga qo'yamiz: 10a + 4 = 17 → **a = 1.3**.

**(c) x = 10 da:** y = 1.3 · 10 + 1 = **14**

![Least squares chizig'i](figures/f20_least_squares.svg)

Qoldiqlar: −0.3, +0.4, +0.1, −0.2. Kvadratlari yig'indisi 0.09 + 0.16 + 0.01 + 0.04 = 0.30. Boshqa hech qanday to'g'ri chiziq bundan kichik yig'indi bermaydi.

> **Real hayotda:** uy maydoni bo'yicha narxini, reklama xarajati bo'yicha sotuvni, temperatura bo'yicha elektr iste'molini bashorat qilish — hammasi chiziqli regressiya bilan boshlanadi.

### Gradient Descent
**G'oya:** tumanli tog'da turibsiz va eng pastki nuqtaga tushishingiz kerak. Atrofni ko'rmaysiz, faqat oyog'ingiz ostidagi qiyalikni sezasiz. Eng tik pastga qaragan yo'nalishda kichik qadam tashlaysiz va takrorlaysiz. Gradient — qiyalik yo'nalishi, learning rate (η) — qadam uzunligi.
```
ΔC ≈ ∇C · Δv,   bu yerda  ∇C = (∂C/∂v₁, ..., ∂C/∂vₘ)ᵀ  (gradient vektori)
Δv = −η · ∇C  deb tanlasak:  ΔC ≈ −η · ‖∇C‖² ≤ 0  → C doim kamayadi
Yangilash qoidasi: v → v' = v − η · ∇C
```
**Kichik misol:** C(v₁, v₂) = v₁² + v₂², boshlanish v = (1, 2), η = 0.1
```
∇C = (2v₁, 2v₂) = (2, 4)
v' = (1, 2) − 0.1·(2, 4) = (0.8, 1.6)
C:  1 + 4 = 5  →  0.64 + 2.56 = 3.2   (kamaydi ✓)
```

![Gradient descent](figures/f21_gd.svg)

O'ng rasm learning rate tanlovining muhimligini ko'rsatadi: η juda kichik bo'lsa minimumga juda sekin yaqinlashadi, juda katta bo'lsa minimumdan o'tib ketib, zigzag qiladi (yanada katta bo'lsa umuman uzoqlashib ketadi).

**Neyron tarmoq uchun:**
```
Cost: C(w, b) = (1/2n) · Σₓ ‖y(x) − a‖²
      Cₓ = ‖y(x) − a‖² / 2,   C = (1/n) Σₓ Cₓ
wₖ → wₖ' = wₖ − η · ∂C/∂wₖ
bₗ → bₗ' = bₗ − η · ∂C/∂bₗ
```

### Belgilashlar (notation)
- **wˡⱼₖ** — (l−1)-qatlamdagi **k**-neyrondan l-qatlamdagi **j**-neyronga og'irlik. Indeks tartibi "qayerga, qayerdan" (j ← k). Bu teskari ko'rinadi, lekin shu tufayli formula oddiy matritsa ko'paytmasiga aylanadi.
- **bˡⱼ** — l-qatlam j-neyronning bias'i.
- **aˡⱼ** — l-qatlam j-neyronning aktivatsiyasi (chiqishi).
```
aˡⱼ = σ( Σₖ wˡⱼₖ · aˡ⁻¹ₖ + bˡⱼ )
Matritsa ko'rinishida:  zˡ = wˡ · aˡ⁻¹ + bˡ,   aˡ = σ(zˡ)
```
wˡ matritsasining **qatori = keyingi qatlam neyroni (j)**, **ustuni = oldingi qatlam neyroni (k)**. O'lchami: (keyingi qatlam neyronlari soni) × (oldingi qatlam neyronlari soni).

### Forward pass mashqi (3 kirish → 4 yashirin)
Rasmdagi og'irliklar: 1-kirishdan yashirin neyronlarga 1, 2, 3, 4; 2-kirishdan 1, 2, 3, 5; 3-kirishdan 1, 2, 3, 6.
a¹ = (0.1, 0.1, 0.7)ᵀ, b² = (3, 4, 5, 6)ᵀ
```
       k=1 k=2 k=3
w² = [  1   1   1 ]   ← 1-yashirin
     [  2   2   2 ]   ← 2-yashirin
     [  3   3   3 ]   ← 3-yashirin
     [  4   5   6 ]   ← 4-yashirin          (o'lchami 4 × 3)

z² = w²·a¹ + b²
1-qator: 1·0.1 + 1·0.1 + 1·0.7 = 0.9               + 3 = 3.9
2-qator: 2·0.1 + 2·0.1 + 2·0.7 = 1.8               + 4 = 5.8
3-qator: 3·0.1 + 3·0.1 + 3·0.7 = 2.7               + 5 = 7.7
4-qator: 4·0.1 + 5·0.1 + 6·0.7 = 0.4+0.5+4.2 = 5.1 + 6 = 11.1
z² = (3.9, 5.8, 7.7, 11.1)ᵀ
```
> **Imtihon maslahati:** Eng ko'p xato — w ni transponirlangan holda yozish. Tekshirish usuli: w² ning ustunlar soni a¹ ning uzunligiga (3) teng bo'lishi kerak.

---

## 13. Back Propagation (10–11-hafta)

### G'oya
Tarmoq xato javob berdi. Har bir og'irlik bu xatoga qancha "aybdor"? Backprop xatoni chiqishdan kirishga qarab orqaga tarqatadi. Har bir neyron o'ziga kelgan xatoni kirish og'irliklariga mos ravishda oldingi qatlamga bo'lib beradi. Bu zavodda nuqsonli mahsulot chiqqanda, har bir bosqichning ulushini oxiridan boshiga qarab aniqlashga o'xshaydi.

Texnik jihatdan bu murakkab funksiya hosilasining zanjir qoidasi (chain rule). Muhim afzalligi: barcha og'irliklarning gradienti **bitta oldinga va bitta orqaga o'tish** bilan hisoblanadi.

### Xato (delta) ta'rifi
```
δˡⱼ ≡ ∂C / ∂zˡⱼ
```
zˡⱼ ni ozgina o'zgartirsak, C qanchalik o'zgaradi. Avval δ topiladi, keyin u orqali ∂C/∂w va ∂C/∂b hisoblanadi.

**⊙ (Hadamard ko'paytma)** — elementma-element ko'paytirish: (1, 2) ⊙ (3, 4) = (3, 8).

### To'rtta asosiy tenglama
```
BP1 (chiqish qatlami xatosi):   δᴸ = ∇ₐC ⊙ σ'(zᴸ) = (aᴸ − y) ⊙ σ'(zᴸ)
BP2 (xatoni orqaga uzatish):    δˡ = ((wˡ⁺¹)ᵀ · δˡ⁺¹) ⊙ σ'(zˡ)
BP3 (bias gradienti):           ∂C/∂bˡⱼ = δˡⱼ
BP4 (og'irlik gradienti):       ∂C/∂wˡⱼₖ = aˡ⁻¹ₖ · δˡⱼ
```
- **BP1:** (aᴸ − y) — qanchalik adashdik. σ'(zᴸ) — neyron qanchalik "sezgir". Bu ifoda C = ½ Σⱼ (yⱼ − aᴸⱼ)² dan kelib chiqadi, chunki ∂C/∂aᴸⱼ = (aᴸⱼ − yⱼ).
- **BP2:** (wˡ⁺¹)ᵀ — xatoni oldinga uzatgan og'irliklar bo'yicha orqaga yuborish. Katta og'irlik — katta ulush.
- **BP4:** "og'irlik gradienti = kirayotgan aktivatsiya × chiqayotgan xato". Kirish 0 bo'lsa, og'irlik o'zgarmaydi (u xatoga ta'sir qilmagan).

### Algoritm
1. **Input x:** a¹ ga kirish qiymatlari qo'yiladi.
2. **Feedforward:** l = 2, 3, ..., L uchun zˡ = wˡaˡ⁻¹ + bˡ, aˡ = σ(zˡ).
3. **Chiqish xatosi:** δᴸ = ∇ₐC ⊙ σ'(zᴸ).
4. **Orqaga tarqatish:** l = L−1, ..., 2 uchun δˡ = ((wˡ⁺¹)ᵀδˡ⁺¹) ⊙ σ'(zˡ).
5. **Gradient:** ∂C/∂wˡⱼₖ = aˡ⁻¹ₖδˡⱼ va ∂C/∂bˡⱼ = δˡⱼ.
6. **Yangilash:** w' = w − η·∂C/∂w, b' = b − η·∂C/∂b.

### MISOL 1: 2 → 3 → 1 tarmoq (slayddagi qo'lda yozilgan misol)

![2-3-1 tarmoq](figures/f22_network.svg)

```
a¹ = [0.3, 0.7]ᵀ
w² = [  1   1 ]      b² = [ −1 ]      w³ = [ 1  −1  1 ]      b³ = [ 1 ]
     [ −1  −1 ]           [ −1 ]
     [  1   1 ]           [  1 ]
```
**1-qadam: z² = w²·a¹ + b²**
```
1-qator: 1·0.3 + 1·0.7        =  1.0  →  1 + (−1) =  0
2-qator: −1·0.3 + (−1)·0.7    = −1.0  → −1 + (−1) = −2
3-qator: 1·0.3 + 1·0.7        =  1.0  →  1 + 1    =  2
z² = [0, −2, 2]ᵀ
```
**2-qadam: a² = σ(z²)**
```
σ(0) = 0.5,   σ(−2) = 1/(1 + e²) = 1/8.389 = 0.119,   σ(2) = 1/(1 + 0.135) = 0.881
a² = [0.5, 0.119, 0.881]ᵀ
```
**3-qadam: z³ = w³·a² + b³ = 1·0.5 − 1·0.119 + 1·0.881 + 1 = 1.262 + 1 = 2.262**
**4-qadam: a³ = σ(2.262) = 1/(1 + e^(−2.262)) = 1/(1 + 0.104) = 0.906**
**5-qadam: σ'(z³) = 0.906 · (1 − 0.906) = 0.906 · 0.094 = 0.085**

**6-qadam: BP1 — δ³ = (a³ − y) · σ'(z³)**
```
y = 1:  δ³ = (0.906 − 1) · 0.085 = −0.094 · 0.085 = −0.008
y = 0:  δ³ = (0.906 − 0) · 0.085 =  0.906 · 0.085 =  0.077
```
Ma'nosi: y = 1 bo'lsa tarmoq deyarli to'g'ri (0.906), xato juda kichik. y = 0 bo'lsa tarmoq qattiq adashgan, xato 10 barobar katta.

**7-qadam: BP3 — bias yangilash** (η = 0.5)
```
y = 1:  b³' = 1 − 0.5·(−0.008) = 1.004       (biroz oshadi → a³ 1 ga yaqinlashadi)
y = 0:  b³' = 1 − 0.5·(0.077)  = 0.9615      (kamayadi → a³ 0 ga yaqinlashadi)
```
**8-qadam: BP4 — ∂C/∂w³₁ₖ = a²ₖ · δ³**
```
y = 1 (δ³ = −0.008):
   [0.5·(−0.008), 0.119·(−0.008), 0.881·(−0.008)] = [−0.004, −0.001, −0.007]
y = 0 (δ³ = 0.077):
   [0.5·0.077,    0.119·0.077,    0.881·0.077]    = [ 0.039,  0.009,  0.068]
```
w³ yangilanishi (y = 0, η = 0.5): w³' = [1, −1, 1] − 0.5·[0.039, 0.009, 0.068] = [0.981, −1.005, 0.966]

E'tibor bering: eng katta o'zgarish w³₁₃ da (0.068). Sababi a²₃ = 0.881 eng katta aktivatsiya, ya'ni bu neyron xatoga eng ko'p hissa qo'shgan.

**9-qadam (qo'shimcha): BP2 — yashirin qatlam xatosi** (y = 0)
```
(w³)ᵀ · δ³ = [1, −1, 1]ᵀ · 0.077 = [0.077, −0.077, 0.077]ᵀ
σ'(z²) = a² ⊙ (1 − a²) = [0.5·0.5, 0.119·0.881, 0.881·0.119] = [0.25, 0.105, 0.105]
δ² = [0.077·0.25, −0.077·0.105, 0.077·0.105] = [0.0193, −0.0081, 0.0081]ᵀ

BP4: ∂C/∂w²ⱼₖ = a¹ₖ · δ²ⱼ  (δ² ustun × a¹ qator)
∂C/∂w² = [  0.0193·0.3   0.0193·0.7 ]   [  0.0058   0.0135 ]
         [ −0.0081·0.3  −0.0081·0.7 ] = [ −0.0024  −0.0057 ]
         [  0.0081·0.3   0.0081·0.7 ]   [  0.0024   0.0057 ]
```

### MISOL 2: 2 → 2 → 1 tarmoq (slayddagi shart, yechimni men ishladim)
```
a¹ = [0.5, 0.5]ᵀ,  y = 0
w² = [ 1  −1 ]    b² = [  0.1 ]    w³ = [ −1  1 ]    b³ = [ −0.5 ]
     [ 1   0 ]         [ −0.1 ]
```
**Feedforward:**
```
z²₁ = 1·0.5 + (−1)·0.5 + 0.1 = 0.1        a²₁ = σ(0.1)    = 0.525
z²₂ = 1·0.5 + 0·0.5    − 0.1 = 0.4        a²₂ = σ(0.4)    = 0.599
z³  = −1·0.525 + 1·0.599 − 0.5 = −0.426   a³  = σ(−0.426) = 0.395
```
**BP1:** δ³ = (0.395 − 0) · 0.395 · (1 − 0.395) = 0.395 · 0.239 = **0.094**
**BP3/BP4 (3-qatlam):** ∂C/∂b³ = 0.094;  ∂C/∂w³ = [0.525·0.094, 0.599·0.094] = [0.050, 0.057]
**BP2:**
```
(w³)ᵀδ³ = [−1·0.094, 1·0.094] = [−0.094, 0.094]
σ'(z²)  = [0.525·0.475, 0.599·0.401] = [0.249, 0.240]
δ²      = [−0.094·0.249, 0.094·0.240] = [−0.0235, 0.0227]
```
**BP3/BP4 (2-qatlam):**
```
∂C/∂b² = [−0.0235, 0.0227]
∂C/∂w² = [ −0.0235·0.5  −0.0235·0.5 ] = [ −0.0118  −0.0118 ]
         [  0.0227·0.5   0.0227·0.5 ]   [  0.0113   0.0113 ]
```

### MISOL 3: Mini-batch imtihon masalasi (2 → 3 → 1, batch = 4) — to'liq
```
w² = [ 0.5  −0.5 ]    b² = [  1 ]    w³ = [ 1  −1  0.5 ]    b³ = [ 0 ]
     [ 1     0   ]         [  0 ]
     [ −1    0.3 ]         [ −1 ]
Kirishlar: x1 = (0,0), x2 = (0,1), x3 = (1,0), x4 = (1,1)
Labellar:  y1 = 0,     y2 = 1,     y3 = 1,     y4 = 0     (bu XOR masalasi)
η = 0.4,  0.001 gacha yaxlitlanadi
```
4 ta kirish bitta matritsaga ustun sifatida yoziladi. Shunda 4 ta forward pass bitta matritsa ko'paytmasi bilan bajariladi:
```
X = [ 0  0  1  1 ]
    [ 0  1  0  1 ]
```
**(a) Z² = w² · X + b²** (b² har bir ustunga qo'shiladi)
```
1-qator (0.5, −0.5):  w·x = [0, −0.5, 0.5, 0]     +1 → [ 1    0.5   1.5   1   ]
2-qator (1, 0):       w·x = [0, 0, 1, 1]           +0 → [ 0    0     1     1   ]
3-qator (−1, 0.3):    w·x = [0, 0.3, −1, −0.7]     −1 → [−1   −0.7  −2    −1.7 ]
```
**(b) A² = σ(Z²)**
```
A² = [ 0.731  0.622  0.818  0.731 ]
     [ 0.5    0.5    0.731  0.731 ]
     [ 0.269  0.332  0.119  0.154 ]
```
**(c) Z³ = w³ · A² + b³ = [1, −1, 0.5] · A² + [0 0 0 0]**
```
1-ustun: 0.731 − 0.5   + 0.5·0.269 = 0.231 + 0.1345 = 0.366
2-ustun: 0.622 − 0.5   + 0.5·0.332 = 0.122 + 0.166  = 0.288
3-ustun: 0.818 − 0.731 + 0.5·0.119 = 0.087 + 0.0595 = 0.147 (aniqrog'i 0.146)
4-ustun: 0.731 − 0.731 + 0.5·0.154 = 0     + 0.077  = 0.077
```
**(d) A³ = σ(Z³) = [0.590, 0.572, 0.537, 0.519]**

Tarmoq hali hech narsani o'rganmagan: hammasiga ~0.55 deydi, lekin to'g'ri javoblar 0, 1, 1, 0.

**(e–h) Har bir kirish uchun δ³ = (a − y) · a · (1 − a)**
```
¹δ³ (y=0): (0.590 − 0) · 0.590 · 0.410 =  0.143
²δ³ (y=1): (0.572 − 1) · 0.572 · 0.428 = −0.105
³δ³ (y=1): (0.537 − 1) · 0.537 · 0.463 = −0.115
⁴δ³ (y=0): (0.519 − 0) · 0.519 · 0.481 =  0.130
```
Ishora ma'nosi: musbat δ — chiqish juda katta, kamaytirish kerak. Manfiy δ — chiqish juda kichik, oshirish kerak.

**(i) O'rtacha ∂C/∂b³** (BP3): (0.143 − 0.105 − 0.115 + 0.130) / 4 = 0.053 / 4 = **0.013**

**(j) O'rtacha ∂C/∂w³** (BP4: a²ₖ · δ³, keyin o'rtacha):
```
∂C/∂w³₁₁ = (0.143·0.731 − 0.105·0.622 − 0.115·0.818 + 0.130·0.731) / 4
         = (0.1045 − 0.0653 − 0.0941 + 0.0950) / 4 = 0.0401/4 = 0.010
∂C/∂w³₁₂ = (0.143·0.5 − 0.105·0.5 − 0.115·0.731 + 0.130·0.731) / 4
         = (0.0715 − 0.0525 − 0.0841 + 0.0950) / 4 = 0.0299/4 = 0.007
∂C/∂w³₁₃ = (0.143·0.269 − 0.105·0.332 − 0.115·0.119 + 0.130·0.154) / 4
         = (0.0385 − 0.0349 − 0.0137 + 0.0200) / 4 = 0.0099/4 = 0.002
∂C/∂w³ = [0.010, 0.007, 0.002]       (matritsa shaklida: (1/4) · δ³ · (A²)ᵀ)
```
**(k) Yangi b³** = 0 − 0.4 · 0.013 = **−0.005**
**(l) Yangi w³** = [1, −1, 0.5] − 0.4 · [0.010, 0.007, 0.002] = **[0.996, −1.003, 0.499]**

**(Qo'shimcha) BP2:** δ² = (w³)ᵀδ³ ⊙ σ'(Z²), bu yerda σ'(Z²) = A² ⊙ (1 − A²). Masalan 1-kirish (δ³ = 0.143):
```
(w³)ᵀ·0.143 = [0.143, −0.143, 0.0715]
σ'(z²)      = [0.731·0.269, 0.5·0.5, 0.269·0.731] = [0.197, 0.25, 0.197]
¹δ²         = [0.0281, −0.0357, 0.0140]
```
To'rttala kirish bo'yicha o'rtacha: ∂C/∂b² ≈ [0.003, −0.003, 0.001]; ∂C/∂w² = (1/4)·δ²·Xᵀ ≈ [[0.002, 0.000], [−0.001, 0.000], [0.001, −0.001]].

### Stochastic va Mini-batch Gradient Descent
- **To'liq gradient (full batch):** barcha n ta kirish bo'yicha ∇C hisoblanadi. Aniq, lekin har bir qadam uchun butun ma'lumotni o'qish kerak. MNIST'da 60 000 rasm, real tizimlarda milliardlab.
- **Stochastic GD:** har bir tasodifiy kirish uchun ∇Cₓ hisoblanadi va darhol yangilanadi. Tez, lekin "shovqinli".
- **Mini-batch GD:** m ta tasodifiy kirish, ularning o'rtacha gradienti ∇C ning yaxshi taxmini:
```
∇C ≈ (1/m) · Σ ∇Cₓⱼ
w → w' = w − (η/m) · Σ ∂Cₓⱼ/∂w
b → b' = b − (η/m) · Σ ∂Cₓⱼ/∂b
```
Analogiya: saylov natijasini bilish uchun hammadan so'ramaymiz, 1000 kishilik tasodifiy so'rovnoma yetarli aniq natija beradi.

Quyidagi grafikda imtihondagi aynan shu XOR tarmog'i (MISOL 3 dagi boshlang'ich og'irliklar bilan) uch xil usulda o'qitilgan. Grafik uchun tezroq ko'rinsin deb η = 4 olingan.

![XOR tarmog'ini o'qitish](figures/f23_training.svg)

Har bir epoxada barcha 4 ta misol bir marta ishlatiladi. Lekin full batch bir epoxada 1 marta, mini-batch (m=2) 2 marta, stochastic 4 marta yangilanadi. Shuning uchun kichik batch tezroq o'rganadi. 600 epoxadan keyin tarmoq XOR ni o'rgangan: chiqishlar ~[0.03, 0.97, 0.98, 0.03], to'g'ri javob [0, 1, 1, 0]. Katta ma'lumotda mini-batch eng ko'p ishlatiladi, chunki u tezlik va barqarorlik o'rtasidagi muvozanatni beradi (GPU ham bir vaqtda m ta misolni parallel hisoblaydi).

> **Real hayotda:** Hozirgi barcha chuqur o'rganish modellari (rasm tanish, nutqni matnga aylantirish, tarjima, ChatGPT kabi til modellari) aynan shu sxema bilan o'qitiladi: mini-batch → forward pass → backprop → gradient descent (yoki uning Adam kabi takomillashgan varianti). Farq faqat qatlam va parametrlar sonida: MNIST tarmog'ida ~12 000 parametr bo'lsa, zamonaviy til modellarida milliardlab.

---

## 14. Mini-batch amaliyoti, BP isboti, Cross-entropy va Deep Learning (12-hafta)

12-hafta to'rt qismdan iborat:

1. Mini-batch gradient descent bo'yicha imtihon uslubidagi 2 ta to'liq masala.
2. BP1–BP4 tenglamalarining isboti (chain rule orqali).
3. Cross-entropy cost funksiyasi: u quadratic cost'dagi "sekin o'rganish" muammosini qanday hal qiladi.
4. Deep learning g'oyasi: murakkab masalani kichik savollarga bo'lish.

### 14.1 Mini-batch gradient descent (eslatma)
**G'oya:** gradientni n ta misolning hammasi bo'yicha emas, tasodifiy tanlangan m ta misol bo'yicha hisoblaymiz. m yetarlicha katta bo'lsa, ularning o'rtachasi haqiqiy gradientga yaqin bo'ladi:
```
∇C ≈ (1/m) · Σⱼ ∇C_Xⱼ
w → w' = w − (η/m) · Σⱼ ∂C_Xⱼ/∂w
b → b' = b − (η/m) · Σⱼ ∂C_Xⱼ/∂b
```
Slayddagi nishon (mishen) rasmi shuni bildiradi: har bir mini-batch qadami markazga to'g'ridan-to'g'ri emas, biroz tebranib boradi, lekin o'rtacha to'g'ri yo'nalishda.

**Imtihon formati (ikkala masalada bir xil):** 4 ta kirish bitta matritsaga ustun sifatida yoziladi, javoblar 0.001 gacha yaxlitlanadi va σ jadvali beriladi:
```
z   :  −2     −1.5   −1     −0.962  −0.5   −0.462  0      0.5    1      1.5    2
σ(z):  0.119  0.182  0.269  0.276   0.378  0.387   0.5    0.622  0.731  0.818  0.881

z   :  1.111  1.122  1.211  1.231   1.308  1.318   1.411  1.422  1.511  2.5    3
σ(z):  0.752  0.754  0.770  0.774   0.787  0.789   0.804  0.806  0.819  0.924  0.953
```

### 14.2 Ma'ruzadagi 1-masala (η = 0.6)
```
w² = [  1  0 ]    b² = [ −1 ]    w³ = [ 1  0  −1 ]    b³ = [ 0 ]
     [  0  1 ]         [  0 ]
     [ −1  0 ]         [  1 ]
X  = [ 0  0  1  1 ]    (x1, x2, x3, x4 — ustunlar)
     [ 0  1  0  1 ]
Y  = [ 0  0  1  1 ]
```
**(a) Z² = w²·X + b²**
```
w²·X = [  0   0   1   1 ]   + b² har bir ustunga →   Z² = [ −1  −1   0   0 ]
       [  0   1   0   1 ]                               [  0   1   0   1 ]
       [  0   0  −1  −1 ]                               [  1   1   0   0 ]
```
**(b) A² = σ(Z²)**
```
A² = [ 0.269  0.269  0.5    0.5   ]
     [ 0.5    0.731  0.5    0.731 ]
     [ 0.731  0.731  0.5    0.5   ]
```
**(c) Z³ = w³·A² + b³ = [1, 0, −1]·A²** (1-qator minus 3-qator; 2-qator 0 ga ko'paytiriladi)
```
Z³ = [ 0.269 − 0.731,  0.269 − 0.731,  0.5 − 0.5,  0.5 − 0.5 ] = [ −0.462, −0.462, 0, 0 ]
```
**(d) A³ = σ(Z³) = [0.387, 0.387, 0.5, 0.5]**

**(e–h) δ³ = (a − y)·a·(1 − a)**
```
¹δ³ (y=0):  (0.387 − 0)·0.387·0.613 =  0.092
²δ³ (y=0):  xuddi shunday            =  0.092
³δ³ (y=1):  (0.5 − 1)·0.5·0.5        = −0.125
⁴δ³ (y=1):  xuddi shunday            = −0.125
```
**(i) O'rtacha ∂C/∂b³** = (0.092 + 0.092 − 0.125 − 0.125)/4 = −0.066/4 = **−0.017**

**(j) O'rtacha ∂C/∂w³** (har bir ustun uchun a²ₖ·δ³, keyin o'rtacha):
```
∂C/∂w³₁₁ = (0.269·0.092 + 0.269·0.092 − 0.5·0.125 − 0.5·0.125)/4     = −0.019
∂C/∂w³₁₂ = (0.5·0.092 + 0.731·0.092 − 0.5·0.125 − 0.731·0.125)/4     = −0.010
∂C/∂w³₁₃ = (0.731·0.092 + 0.731·0.092 − 0.5·0.125 − 0.5·0.125)/4     =  0.002
∂C/∂w³   = [−0.019, −0.010, 0.002]
```
**(k) Yangi b³** = 0 − 0.6·(−0.017) = **0.010**
**(l) Yangi w³** = [1, 0, −1] − 0.6·[−0.019, −0.010, 0.002] = **[1.011, 0.006, −1.001]**

Talqin: 3- va 4-kirishlarda (y = 1) chiqish 0.5, ya'ni juda kichik. Shuning uchun b³ oshdi. w³₁₃ salgina kamaydi, chunki 3-yashirin neyron (a²₃ = 0.731) aynan y = 0 bo'lgan kirishlarda faol.

### 14.3 Ma'ruzadagi 2-masala (η = 0.8)
```
w² = [ 0.5  −0.5 ]    b² = [ 1 ]    w³ = [ 1  1  0 ]    b³ = [ 0 ]
     [ 0     0   ]         [ 0 ]
     [ 1     1   ]         [ 1 ]
Y  = [ 0  0  1  0 ]       (X oldingi masaladagi bilan bir xil)
```
**(a)**
```
w²·X = [ 0  −0.5  0.5  0 ]   + b²  →   Z² = [ 1    0.5   1.5   1 ]
       [ 0   0    0    0 ]                  [ 0    0     0     0 ]
       [ 0   1    1    2 ]                  [ 1    2     2     3 ]
```
**(b)**
```
A² = [ 0.731  0.622  0.818  0.731 ]
     [ 0.5    0.5    0.5    0.5   ]
     [ 0.731  0.881  0.881  0.953 ]
```
**(c)** Z³ = [1, 1, 0]·A² = 1-qator + 2-qator = **[1.231, 1.122, 1.318, 1.231]**
**(d)** A³ = **[0.774, 0.754, 0.789, 0.774]**

**(e–h)**
```
¹δ³ (y=0):  0.774·0.774·0.226          =  0.135
²δ³ (y=0):  0.754·0.754·0.246          =  0.140
³δ³ (y=1):  (0.789 − 1)·0.789·0.211    = −0.035
⁴δ³ (y=0):  0.774·0.774·0.226          =  0.135
```
**(i)** ∂C/∂b³ = (0.135 + 0.140 − 0.035 + 0.135)/4 = **0.094**

**(j)**
```
∂C/∂w³₁₁ = (0.731·0.135 + 0.622·0.140 − 0.818·0.035 + 0.731·0.135)/4 = 0.064
∂C/∂w³₁₂ = (0.5·0.135 + 0.5·0.140 − 0.5·0.035 + 0.5·0.135)/4         = 0.047
∂C/∂w³₁₃ = (0.731·0.135 + 0.881·0.140 − 0.881·0.035 + 0.953·0.135)/4 = 0.080
```
**(k)** b³' = 0 − 0.8·0.094 = **−0.075**
**(l)** w³' = [1, 1, 0] − 0.8·[0.064, 0.047, 0.080] = **[0.949, 0.962, −0.064]**

Talqin: 4 ta kirishdan 3 tasida y = 0, lekin tarmoq hammasiga ~0.77 deydi. Shuning uchun o'rtacha gradient musbat va hamma og'irliklar hamda bias kamayadi.

> **Imtihon maslahati:** 2-qatlamdagi δ² ham so'ralishi mumkin. 1-masalada w³ ning 2-elementi 0, shuning uchun BP2 bo'yicha δ²₂ = 0·δ³·σ'(z²₂) = 0. Ya'ni 2-yashirin neyronning og'irliklari bu qadamda umuman o'zgarmaydi. 2-masalada esa w³₃ = 0, shuning uchun 3-yashirin neyron o'zgarmaydi. Bunday "nol" joylarni oldindan ko'rish vaqtni tejaydi.

### 14.4 BP1–BP4 isboti
Hammasi bitta g'oyaga tayanadi: **chain rule** (murakkab funksiya hosilasi). Agar C qandaydir oraliq o'zgaruvchilar u₁, u₂, … orqali x ga bog'liq bo'lsa:
```
∂C/∂x = Σₖ (∂C/∂uₖ) · (∂uₖ/∂x)
```
Boshlang'ich ta'rif: **δˡⱼ = ∂C/∂zˡⱼ**.

**BP1 isboti** (chiqish qatlami):
```
δᴸⱼ = ∂C/∂zᴸⱼ = Σₖ (∂C/∂aᴸₖ)·(∂aᴸₖ/∂zᴸⱼ)
```
aᴸₖ = σ(zᴸₖ) faqat o'zining zᴸₖ siga bog'liq. Demak k ≠ j bo'lganda ∂aᴸₖ/∂zᴸⱼ = 0 va yig'indidan faqat k = j qoladi:
```
δᴸⱼ = (∂C/∂aᴸⱼ)·(∂aᴸⱼ/∂zᴸⱼ) = (∂C/∂aᴸⱼ)·σ'(zᴸⱼ)          ■
```
Quadratic cost uchun ∂C/∂aᴸⱼ = (aᴸⱼ − yⱼ), shuning uchun δᴸ = (aᴸ − y) ⊙ σ'(zᴸ).

**BP2 isboti** (xatoni orqaga uzatish). zˡⱼ keyingi qatlamdagi **barcha** zˡ⁺¹ₖ larga ta'sir qiladi:
```
δˡⱼ = ∂C/∂zˡⱼ = Σₖ (∂C/∂zˡ⁺¹ₖ)·(∂zˡ⁺¹ₖ/∂zˡⱼ) = Σₖ (∂zˡ⁺¹ₖ/∂zˡⱼ)·δˡ⁺¹ₖ
```
Endi ∂zˡ⁺¹ₖ/∂zˡⱼ ni topamiz:
```
zˡ⁺¹ₖ = Σⱼ wˡ⁺¹ₖⱼ·aˡⱼ + bˡ⁺¹ₖ = Σⱼ wˡ⁺¹ₖⱼ·σ(zˡⱼ) + bˡ⁺¹ₖ
∂zˡ⁺¹ₖ/∂zˡⱼ = wˡ⁺¹ₖⱼ·σ'(zˡⱼ)
```
O'rniga qo'yamiz:
```
δˡⱼ = Σₖ wˡ⁺¹ₖⱼ·δˡ⁺¹ₖ·σ'(zˡⱼ)
```
Σₖ wˡ⁺¹ₖⱼ·δˡ⁺¹ₖ — bu (wˡ⁺¹)ᵀ·δˡ⁺¹ vektorning j-elementi (k bo'yicha yig'ilyapti, ya'ni w ning j-**ustuni**). Shuning uchun δˡ = ((wˡ⁺¹)ᵀδˡ⁺¹) ⊙ σ'(zˡ). ■

**BP3 isboti:**
```
∂C/∂bˡⱼ = Σₖ (∂C/∂zˡₖ)·(∂zˡₖ/∂bˡⱼ)
```
zˡₖ = Σ wˡₖₕaˡ⁻¹ₕ + bˡₖ ichida bˡⱼ faqat k = j bo'lganda qatnashadi va uning koeffitsienti 1:
```
∂C/∂bˡⱼ = (∂C/∂zˡⱼ)·1 = δˡⱼ          ■
```
**BP4 isboti:**
```
∂C/∂wˡⱼₖ = Σᵢ (∂C/∂zˡᵢ)·(∂zˡᵢ/∂wˡⱼₖ),     zˡᵢ = Σₕ wˡᵢₕ·aˡ⁻¹ₕ + bˡᵢ
```
wˡⱼₖ faqat i = j va h = k bo'lgan hadda bor, uning koeffitsienti aˡ⁻¹ₖ:
```
∂zˡⱼ/∂wˡⱼₖ = aˡ⁻¹ₖ   →   ∂C/∂wˡⱼₖ = δˡⱼ·aˡ⁻¹ₖ          ■
```

> **Eslab qolish uchun:** BP1 va BP2 — δ ni topish (birinchisi oxirgi qatlam, ikkinchisi qolganlari). BP3 va BP4 — δ dan gradientga o'tish. Isbotlarda har safar bitta hiyla ishlatiladi: yig'indidagi hadlarning ko'pchiligi 0 ga teng, chunki o'zgaruvchi faqat bitta hadda qatnashadi.

### 14.5 Cross-entropy cost funksiyasi

**Muammo: sekin o'rganish (learning slowdown).** Odam katta xato qilsa, odatda tezroq o'rganadi. Quadratic cost bilan sigmoid neyron esa aksincha ishlaydi: qattiq adashganda juda sekin o'rganadi.

**Ma'ruzadagi tajriba:** bitta neyron, kirish x = 1, kerakli javob y = 0, η = 0.15.
```
C = (y − a)²/2
∂C/∂w = (a − y)·σ'(z)·x = a·σ'(z)          (x = 1, y = 0)
∂C/∂b = (a − y)·σ'(z)   = a·σ'(z)
```
```
Boshlanish        z     a       σ'(z)    ∂C/∂b (quadratic)
w = 0.6, b = 0.9  1.5   0.818   0.149    0.818·0.149 = 0.122
w = b = 2         4     0.982   0.018    0.982·0.018 = 0.017
```
Ikkinchi holatda xato kattaroq (0.98 va 0.82), lekin gradient **7 barobar kichik**. Sababi σ'(4) ≈ 0.018: neyron "to'yingan", sigmoid egri chizig'i deyarli tekis. Shuning uchun ikkinchi tarmoq ~150 epoxa davomida deyarli joyidan qimirlamaydi.

![Quadratic va cross-entropy cost bilan o'rganish](figures/f25_cross_entropy.svg)

**Yechim: cross-entropy cost**
```
C = −(1/n) · Σₓ [ y·ln a + (1 − y)·ln(1 − a) ]
```
**Bu haqiqatan cost funksiyami?** Ikkita shart bajariladi:
1. **C > 0.** a 0 va 1 orasida, shuning uchun ln a va ln(1 − a) manfiy. Oldidagi minus ishorasi C ni musbat qiladi.
2. **To'g'ri javobga yaqinlashganda C → 0.** y = 0 va a ≈ 0 bo'lsa, C ≈ −ln(1) = 0. y = 1 va a ≈ 1 bo'lsa ham C ≈ 0.

Misol: y = 1, a = 0.9 → C = −ln 0.9 = 0.105 (kichik). y = 1, a = 0.1 → C = −ln 0.1 = 2.303 (katta).

**Sekin o'rganish muammosini hal qiladimi?** Hosilani hisoblaymiz (a = σ(z)):
```
∂C/∂wⱼ = −(1/n) Σₓ ( y/σ(z) − (1 − y)/(1 − σ(z)) ) · ∂σ/∂wⱼ
       = −(1/n) Σₓ ( y/σ(z) − (1 − y)/(1 − σ(z)) ) · σ'(z)·xⱼ
       =  (1/n) Σₓ σ'(z)·xⱼ / (σ(z)(1 − σ(z))) · (σ(z) − y)
```
σ'(z) = σ(z)(1 − σ(z)), shuning uchun kasrdagi σ'(z) **qisqarib ketadi**:
```
∂C/∂wⱼ = (1/n) Σₓ xⱼ·(σ(z) − y)
∂C/∂b  = (1/n) Σₓ (σ(z) − y)
```
Gradient endi faqat xatoga, ya'ni (a − y) ga proporsional. Xato qancha katta bo'lsa, o'rganish shuncha tez. w = b = 2 holatida ∂C/∂b = 0.982, quadratic'dagi 0.017 dan 57 barobar katta. Grafikda cross-entropy bilan ikkala boshlanish ham taxminan bir xil tezlikda o'rganadi.

> **Qachon cross-entropy ishlatiladi?** Chiqish neyronlari sigmoid bo'lsa, deyarli har doim quadratic cost'dan yaxshiroq. Bugun klassifikatsiya modellarining ko'pchiligi (rasm tanish, spam filtri, til modellari) cross-entropy'ning bir turi bilan o'qitiladi.

### 14.6 Deep Learning sari

**Muammo:** tarmoqdagi og'irlik va bias'lar avtomatik o'rganiladi. Natijada har bir neyron nima qilayotganini tushunish qiyin. Olimlar inson miyasi va neyron tarmoqlar qanday ishlashini tushunishga harakat qilmoqda, lekin ikkalasini ham to'liq tushunmasligimiz mumkin.

**G'oya: masalani kichik masalalarga bo'lish.** "Rasmda yuz bormi?" degan savolga bitta neyron javob berishi qiyin. Lekin uni kichikroq savollarga bo'lish mumkin:

![Yuzni aniqlash masalasini bo'lish](figures/f26_deep_face.svg)

Agar kichik savollarning javobi "ha" yoki "ehtimol ha" bo'lsa, chiqish neyroni "bu yuz" deydi. Har bir kichik savolni yana bo'lish mumkin: "Tepada chapda ko'z bormi?" → "Qosh bormi?", "Kipriklar bormi?", "Ko'z qorachig'i bormi?". Bu savollar yanada oddiyroq: ular piksellar darajasidagi chiziq va shakllarni aniqlaydi.

Shunday qilib **ko'p yashirin qatlamli (deep) tarmoq** paydo bo'ladi:
- birinchi qatlamlar oddiy narsalarni (qirralar, chiziqlar) taniydi;
- o'rta qatlamlar ularni murakkabroq shakllarga (ko'z, burun) birlashtiradi;
- oxirgi qatlamlar butun obyekt haqida qaror qiladi.

Muhimi: bu savollarni biz qo'lda yozmaymiz. Tarmoq backprop va gradient descent orqali ularni o'zi o'rganadi.

> **Real hayotda:** smartfonlardagi Face ID, ijtimoiy tarmoqlarda rasmdagi odamlarni belgilash, tibbiyotda rentgen va MRT rasmlaridan kasallikni aniqlash, o'zi yuradigan avtomobillarda piyoda va belgilarni tanish — hammasi ko'p qatlamli (odatda konvolyutsion) neyron tarmoqlarga asoslangan. Ularning birinchi qatlamlari aynan qirra va chiziqlarni aniqlashini tadqiqotchilar vizualizatsiya qilib ko'rsatgan.

---

## 15. Imtihon uchun formulalar ro'yxati

```
MAPREDUCE
  Map: (k,v) → list(k',v')       Reduce: (k', list(v')) → list(k'',v'')
  Partition = hash(key) mod R
  HDFS: bloklar = ceil(hajm / 128MB), nusxalar = bloklar × 3

PAGERANK
  rᵢ = d · Σ rⱼ/cⱼ + (1−d)/|D|          (barcha r lar yig'indisi = 1)

JACCARD
  J(A,B) = |A ∩ B| / |A ∪ B|

K-MEANS
  markaz = nuqtalar o'rtachasi;  d = √(Δx² + Δy²)
  Silhouette s = (n − i) / max(n, i)

APRIORI
  support(X→Y)    = count(X∪Y) / N
  confidence(X→Y) = count(X∪Y) / count(X)
  Pruning: biror (k−1) qism-to'plami frequent bo'lmasa → nomzod o'chadi

DECISION TREE
  Info(D)   = −Σ pᵢ log₂ pᵢ
  Info_A(D) = Σ |Dⱼ|/|D| · Info(Dⱼ)
  Gain(A)   = Info(D) − Info_A(D)
  log₂(a/b) = log₂a − log₂b

BAHOLASH
  Accuracy = (TP+TN)/All      Error = (FP+FN)/All
  Sensitivity = Recall = TP/P Specificity = TN/N
  Precision = TP/(TP+FP)      F1 = 2PR/(P+R)

ADABOOST
  error(M) = Σ wⱼ · err(Xⱼ)     (xato yozuvlar og'irliklari yig'indisi)
  To'g'ri yozuvlar: w × error/(1−error), keyin normallashtirish
  Ovoz og'irligi = log((1−error)/error)

LEAST SQUARES
  a·Σx² + b·Σx = Σxy
  a·Σx  + b·n  = Σy

NEYRON TARMOQ
  z = wa + b,   a = σ(z) = 1/(1+e^(−z)),   σ'(z) = σ(z)(1−σ(z))
  BP1: δᴸ = (aᴸ − y) ⊙ σ'(zᴸ)
  BP2: δˡ = ((wˡ⁺¹)ᵀ δˡ⁺¹) ⊙ σ'(zˡ)
  BP3: ∂C/∂b = δ
  BP4: ∂C/∂wⱼₖ = aₖ(oldingi qatlam) · δⱼ
  Yangilash: w' = w − η·∂C/∂w,   b' = b − η·∂C/∂b
  Mini-batch: gradientlarning o'rtachasi olinadi (1/m)

CROSS-ENTROPY
  C = −(1/n) Σ [y·ln a + (1−y)·ln(1−a)]
  ∂C/∂wⱼ = (1/n) Σ xⱼ(a − y)      ∂C/∂b = (1/n) Σ (a − y)    (σ' yo'q!)
  Quadratic: ∂C/∂w = (a − y)σ'(z)x  → a≈0 yoki a≈1 da sekin o'rganadi
```

### Imtihonda ko'p uchraydigan xatolar
1. **Confidence'da maxraj:** X → Y uchun count(X) ga bo'linadi, count(Y) ga emas.
2. **Apriori pruning'ni unutish:** self-join'dan keyin barcha (k−1) qism-to'plamlarni tekshiring.
3. **Info_A(D) da og'irlikni unutish:** har bir Info(Dⱼ) ni |Dⱼ|/|D| ga ko'paytiring.
4. **Precision va Recall'ni almashtirish:** Precision maxrajida *bashorat qilingan* musbatlar (TP+FP), Recall maxrajida *haqiqiy* musbatlar (TP+FN).
5. **AdaBoost'da noto'g'ri yozuvni ko'paytirish:** error/(1−error) ga faqat TO'G'RI klassifikatsiya qilinganlar ko'paytiriladi, keyin hammasi normallashtiriladi.
6. **w matritsasini transponirlash:** qator = keyingi qatlam, ustun = oldingi qatlam.
7. **BP4 da a ni noto'g'ri qatlamdan olish:** ∂C/∂wˡ uchun aˡ⁻¹ (oldingi qatlam) ishlatiladi.
8. **Mini-batch'da o'rtachani unutish:** gradientlar yig'indisi m ga bo'linadi.
9. **K-means'da markazni eski bo'linish bilan hisoblash:** markaz har doim *yangi* biriktirilgan nuqtalar bo'yicha qayta hisoblanadi.
10. **PageRank iteratsiyasida yangi va eski qiymatlarni aralashtirish:** bitta iteratsiya ichida faqat oldingi iteratsiya qiymatlari ishlatiladi.

<div style="page-break-before: always"></div>

## 16. Mashq masalalar

Bu masalalar ma'ruzalardagi va imtihondagi masalalar uslubida tuzilgan, lekin raqamlari yangi. Avval o'zingiz yechib ko'ring, keyin keyingi bo'limdagi javob bilan solishtiring. Barcha javoblar kompyuterda tekshirilgan.

**Qanday ishlatish kerak:** qog'oz va kalkulyator oling, har bir masalaga 10–15 daqiqa ajrating. Qiynalsangiz, avval qo'llanmaning tegishli bo'limini qayta o'qing, keyin javobga qarang.

### M1. MapReduce Word Count va Combine
Ikkita Mapper bor. 1-Mapper ikkita qatorni oladi: `"big data big"` va `"data map"`. 2-Mapper bitta qatorni oladi: `"map big data"`.

- (a) Har bir Mapper qanday (kalit, qiymat) juftliklarini chiqaradi? Jami nechta juftlik?
- (b) Har bir mashinada Combine ishlatilsa, nechta juftlik qoladi?
- (c) Shuffle'dan keyin Reducer'ga qanday ro'yxatlar keladi va yakuniy natija qanday?

### M2. HDFS va Partitioner
- (a) 700 MB fayl HDFS'ga yozildi (blok = 128 MB, replikatsiya = 3). Nechta blok hosil bo'ladi? Oxirgi blok hajmi qancha? Diskdan jami qancha joy egallaydi?
- (b) 4 ta Reducer bor. `hash("data") = 22`, `hash("big") = 13`, `hash("map") = 8`. Har bir kalit qaysi Reducer'ga boradi (0 dan raqamlang)?

### M3. PageRank
3 ta sahifa: A → B, B → A, B → C, C → A. d = 0.85, boshlang'ich qiymat har biriga 1/3.

- (a) Har bir sahifaning chiquvchi linklari soni (c) qancha?
- (b) 2 ta iteratsiya bajaring.
- (c) Nima uchun C eng past qiymat oladi?

### M4. Jaccard va tavsiya
U1 = {A, B, C}, U2 = {A, C, D}, U3 = {B, E} (foydalanuvchilar ko'rgan filmlar).

- (a) Barcha juftliklar uchun Jaccard o'xshashligini hisoblang.
- (b) U1 ga qaysi film tavsiya qilinadi?

### M5. K-means (K = 3)
Nuqtalar: P1(2,10), P2(2,5), P3(8,4), P4(5,8), P5(7,5), P6(6,4), P7(1,2), P8(4,9).
Boshlang'ich markazlar: C1 = P1(2,10), C2 = P4(5,8), C3 = P7(1,2). Evklid masofasidan foydalaning.

- (a) 1-iteratsiya: har bir nuqtani klasterga biriktiring va yangi markazlarni toping.
- (b) Algoritm to'xtaguncha davom eting. Nechta iteratsiya kerak bo'ldi? Yakuniy klasterlar qanday?

### M6. Apriori, qoidalar, closed/max
```
T1: Non, Sut, Tuxum          T4: Sut, Tuxum
T2: Non, Sut                 T5: Non, Sut, Tuxum, Yog'
T3: Non, Yog'                T6: Non, Sut, Tuxum
```
min_sup = 3 (absolute), min_conf = 70%.

- (a) L1, C2, L2, C3, L3 ni toping.
- (b) Eng uzun frequent itemsetdan barcha qoidalarni tuzing va kuchli qoidalarni ajrating.
- (c) Qaysi frequent itemsetlar closed, qaysilari max?

### M7. Decision Tree
```
#  Ob-havo    Namlik   O'yin bo'ladimi?
1  sunny      high     no
2  sunny      high     no
3  overcast   high     yes
4  rain       high     yes
5  rain       normal   yes
6  rain       normal   no
7  overcast   normal   yes
8  sunny      normal   yes
```
- (a) Info(D) ni hisoblang.
- (b) Gain(Ob-havo) va Gain(Namlik) ni hisoblang.
- (c) Ildizga qaysi atribut qo'yiladi?

Yordam: log₂3 = 1.585, log₂5 = 2.322, log₂(3/8) = −1.415, log₂(5/8) = −0.678, log₂(1/3) = −1.585, log₂(2/3) = −0.585, log₂(1/4) = −2, log₂(3/4) = −0.415.

### M8. Modelni baholash
Saraton skrining testi 1000 kishida sinaldi: TP = 90, FN = 10, FP = 30, TN = 870.

- (a) Accuracy, Error rate, Sensitivity, Specificity, Precision, F1 ni hisoblang.
- (b) Test "musbat" degan odamning haqiqatan kasal bo'lish ehtimoli qancha?
- (c) Bu test uchun qaysi metrika eng muhim va nima uchun?

### M9. AdaBoost
d = 5, boshlang'ich og'irliklar 0.2. D1 uchun tanlov: (X1, X2, X4, X4, X5). M1 X5 ni noto'g'ri, qolganlarini to'g'ri klassifikatsiya qildi.

- (a) error(M1) ni toping.
- (b) Yangilangan va normallashtirilgan og'irliklarni toping.
- (c) M1 ning ovoz og'irligini toping (natural log).

### M10. Least Squares
Ma'lumot: (1,2), (2,3), (3,5), (4,6), (5,9). Model y = ax + b.

- (a) Ikkita chiziqli tenglamani yozing.
- (b) a va b ni toping.
- (c) x = 7 da y ni bashorat qiling.

### M11. Gradient Descent
C(v₁, v₂) = v₁² + 3v₂², boshlanish v = (2, 1), η = 0.1. 2 ta qadam bajaring va har qadamda C ni hisoblang.

### M12. Back Propagation (2 → 2 → 1)
```
a¹ = [1, 0]ᵀ,  y = 1,  η = 1
w² = [  0.5  −1 ]    b² = [ 0   ]    w³ = [ 1  2 ]    b³ = [ −1 ]
     [ −0.5   1 ]         [ 0.5 ]
```
Yordam: σ(0) = 0.5, σ(0.5) = 0.622, σ(0.622) = 0.651.

- (a) z², a², z³, a³ ni hisoblang (feedforward).
- (b) δ³ (BP1) va δ² (BP2) ni toping.
- (c) ∂C/∂w³, ∂C/∂b³, ∂C/∂w², ∂C/∂b² ni toping (BP3, BP4).
- (d) Yangilangan og'irlik va bias'larni yozing.

### M13. Qisqa nazariy savollar
1. Combine funksiyasini o'rtacha qiymat (average) hisoblashda to'g'ridan-to'g'ri ishlatish mumkinmi? Nima uchun?
2. Apriori'da {A, B, D} nomzodi C3 dan nima uchun o'chirilishi mumkin, uni bazada sanamasdan turib?
3. Ma'lumotlarning 99% i "yo'q" sinfiga tegishli. Model hammaga "yo'q" desa, accuracy qancha bo'ladi va bu model yaxshimi?
4. Bagging va Boosting'ning asosiy farqi nimada?
5. Nima uchun neyron tarmoqlarda step funksiya o'rniga sigmoid ishlatiladi?
6. Mini-batch gradient descent'ning full batch'ga nisbatan afzalligi nimada?

<div style="page-break-before: always"></div>

### Qo'shimcha masalalar: Apriori

### A1. To'liq Apriori (pruning bilan)
```
T1: D, E           T4: A, B, C, D     T7: A, B, C
T2: B, C, E        T5: B, C, E        T8: B, D, E
T3: B, C           T6: A, B, D        T9: A, B, D, E
```
min_sup = 3 (absolute), min_conf = 75%.

- (a) C1 va L1 ni toping.
- (b) C2 ni tuzing, sanang va L2 ni toping.
- (c) C3 ni self-join va pruning bilan tuzing. Qaysi nomzodlar bazani o'qimasdan o'chiriladi va nima uchun?
- (d) L3 ni toping. Jami nechta frequent itemset bor? Apriori nechta nomzodni sanadi (31 ta mumkin bo'lgan to'plamdan)?
- (e) Eng uzun frequent itemsetdan barcha qoidalarni tuzing, kuchlilarini ajrating.
- (f) Qaysi frequent itemsetlar closed va qaysilari max?

### A2. Faqat self-join va pruning
- (a) L2 = {AB, AC, AD, BC, BD, CE}. C3 ni toping.
- (b) L3 = {ABC, ABD, ACD, ACE, BCD, BCE}. C4 ni toping.

### A3. Support va confidence (son jadvalidan)
Do'konda 1000 ta chek bor. Sonlar:
```
Laptop: 200     Sichqoncha: 300     Sumka: 100
{Laptop, Sichqoncha}: 150     {Laptop, Sumka}: 80     {Laptop, Sichqoncha, Sumka}: 60
```
min_sup = 10%, min_conf = 60%. Quyidagi qoidalar uchun support va confidence ni toping va kuchli ekanini aniqlang:

1. Laptop → Sichqoncha
2. Sichqoncha → Laptop
3. Sumka → Laptop
4. Laptop ∧ Sichqoncha → Sumka
5. Laptop ∧ Sumka → Sichqoncha

### A4. Apriori MapReduce'da
A1 dagi baza 2 ta Mapper'ga bo'lingan: 1-Mapper T1–T5 ni, 2-Mapper T6–T9 ni oladi. Nomzodlar C3 = {ABD, BDE}.

- (a) Har bir Mapper qanday (kalit, qiymat) juftliklarini chiqaradi?
- (b) Reducer nimani hisoblaydi va natija qanday?
- (c) Nima uchun hamma Mapper'lar nomzodlar ro'yxatini oldindan olishi kerak (broadcast)?

### Qo'shimcha masalalar: Back Propagation

Bu masalalarda σ qiymatlari "Yordam" qatorida beriladi. Imtihonda ham odatda shunday bo'ladi.

### B1. Bitta neyron, 2 qadam
Bitta kirish x = 1, og'irlik w = 0.6, bias b = 0.9, y = 0, η = 1. Cost C = (y − a)²/2.
Yordam: σ(1.5) = 0.818, σ(1.256) = 0.778.

- (a) z, a, δ ni hisoblang va w, b ni yangilang.
- (b) Yangi w, b bilan yana bir qadam bajaring.
- (c) Chiqish a qanday o'zgardi? To'g'ri yo'nalishdami?

### B2. 2 → 3 → 1, hamma z = 0 bo'lgan holat
```
a¹ = [1, 1]ᵀ,  y = 0,  η = 0.5
w² = [  1    −1  ]    b² = [  0 ]    w³ = [ 1  −2  1 ]    b³ = [ 0 ]
     [  0.5   0.5]         [ −1 ]
     [ −1     0  ]         [  1 ]
```
- (a) Feedforward: z², a², z³, a³.
- (b) δ³ va δ².
- (c) Barcha gradientlar va yangilangan og'irliklar.
- (d) Nima uchun δ² ning 2-elementi boshqalaridan 2 barobar katta va ishorasi teskari?

### B3. Ikkita chiqishli tarmoq (2 → 2 → 2)
```
a¹ = [0, 1]ᵀ,  y = [1, 0]ᵀ
w² = [  1  2 ]    b² = [ −2 ]    w³ = [  1  1 ]    b³ = [ 0 ]
     [ −1  0 ]         [  1 ]         [ −1  1 ]         [ 0 ]
```
Yordam: σ(0) = 0.5, σ(1) = 0.731, σ(1.231) = 0.774, σ(0.231) = 0.557.

- (a) Feedforward va cost C = ½ Σ (yⱼ − a³ⱼ)².
- (b) δ³ (vektor, ikki elementli) va δ².
- (c) ∂C/∂w³ (2 × 2 matritsa) va ∂C/∂w² (2 × 2 matritsa).
- (d) Nima uchun ∂C/∂w² ning 1-ustuni butunlay 0?

### B4. Mini-batch (batch = 2), 1 → 2 → 1
```
w² = [  1 ]    b² = [ 0 ]    w³ = [ 1  1 ]    b³ = [ −1 ]
     [ −1 ]         [ 0 ]
Misollar: (x = 0, y = 1) va (x = 2, y = 0),   η = 1
```
Yordam: σ(0) = 0.5, σ(2) = 0.881, σ(−2) = 0.119.

- (a) Har bir misol uchun feedforward va δ³, δ².
- (b) Har bir misol uchun gradientlar, keyin ularning o'rtachasi.
- (c) Yangilangan og'irlik va bias'lar. Nima uchun b³ o'zgarmadi?

### B5. O'lchamlar va tushunchalar
1. Tarmoq 784 → 30 → 10. w², b², w³, b³ ning o'lchamlarini yozing. Jami nechta parametr (og'irlik + bias) bor?
2. Chiqish neyronida z = 10. δ ning kattaligi haqida nima deyish mumkin va bu nima uchun muammo?
3. a³ > y bo'lsa, δ³ ning ishorasi qanday? Gradient descent b³ ni oshiradimi yoki kamaytiradimi?
4. Kirish a¹ₖ = 0 bo'lsa, w²ⱼₖ og'irliklari bu qadamda o'zgaradimi? Qaysi formula buni ko'rsatadi?
5. BP2 da nima uchun wˡ⁺¹ emas, (wˡ⁺¹)ᵀ ishlatiladi?

### B6. Xatoni toping
Talaba B2 dagi tarmoq uchun quyidagicha yozdi:
```
∂C/∂w³ = δ³ · (a¹)ᵀ = 0.125 · [1, 1] = [0.125, 0.125]
δ²     = (w³)ᵀ · δ³ = [0.125, −0.25, 0.125]
```
Ikkala qatordagi xatoni toping va to'g'risini yozing.

<div style="page-break-before: always"></div>

### Qo'shimcha masalalar: Decision Tree

### D1. To'liq daraxt qurish
Bank kredit berish qarorlari:
```
#   Daromad   Ish   Kredit tarixi   Kredit berildi?
1   past      yo'q  yomon           no
2   past      bor   yomon           no
3   past      bor   yaxshi          yes
4   o'rta     yo'q  yomon           no
5   o'rta     bor   yaxshi          yes
6   o'rta     bor   yomon           yes
7   o'rta     yo'q  yaxshi          no
8   yuqori    bor   yaxshi          yes
9   yuqori    yo'q  yaxshi          yes
10  yuqori    bor   yomon           yes
```
Yordam:
```
log₂(0.6) = −0.737   log₂(0.4) = −1.322   log₂(1/3) = −1.585   log₂(2/3) = −0.585
log₂(5/6) = −0.263   log₂(1/6) = −2.585   log₂(0.8) = −0.322   log₂(0.2) = −2.322
log₂(1/4) = −2       log₂(3/4) = −0.415
```
- (a) Info(D) ni hisoblang.
- (b) Gain(Daromad), Gain(Ish), Gain(Kredit tarixi) ni hisoblang. Ildizga qaysi atribut qo'yiladi?
- (c) Har bir shox uchun keyingi bo'linishni toping va to'liq daraxtni chizing.
- (d) Daraxtdan IF-THEN qoidalarini yozing.

### D2. Entropiyani tez baholash
Quyidagi tugunlarning entropiyasini hisoblang va eng "toza"dan eng "aralash"gacha tartiblang:

(4 yes, 4 no), (8 yes, 0 no), (6 yes, 2 no), (7 yes, 1 no), (1 yes, 3 no), 3 ta sinf: (2, 2, 2).

Yordam: log₂(1/8) = −3, log₂(7/8) = −0.193, log₂3 = 1.585.

### D3. Daraxtdan foydalanish va baholash
D1 da qurilgan daraxtni 4 ta yangi mijozda sinab ko'ring:
```
#   Daromad   Ish   Tarix    Haqiqiy javob
A   past      bor   yaxshi   yes
B   o'rta     yo'q  yaxshi   no
C   yuqori    yo'q  yomon    yes
D   o'rta     bor   yomon    no
```
- (a) Har bir mijoz uchun daraxt bashoratini toping.
- (b) Confusion matrix tuzing ("yes" — musbat sinf).
- (c) Accuracy, Precision va Recall ni hisoblang.

### D4. Nazariy savollar
1. D1 jadvaliga har bir qatorda har xil bo'lgan "Mijoz ID" ustuni qo'shildi. Gain(ID) qancha bo'ladi? Uni ildizga qo'yish to'g'rimi?
2. Tugunda 3 ta yes va 2 ta no bor, lekin ishlatiladigan atribut qolmadi. Bu tugun qanday barg bo'ladi?
3. Gain = 0 bo'lishi nimani anglatadi? Gain = Info(D) bo'lishi-chi?

### Qo'shimcha masalalar: AdaBoost

### E1. Bitta raund (takrorlangan yozuv bilan)
d = 4, boshlang'ich og'irliklar 0.25. D1 uchun tanlov: (X1, X1, X3, X4). M1 X4 ni noto'g'ri, X1 va X3 ni to'g'ri klassifikatsiya qildi.

- (a) error(M1) ni toping.
- (b) Yangilangan va normallashtirilgan og'irliklarni toping. X1 ikki marta tanlangani natijaga ta'sir qiladimi?
- (c) M1 ning ovoz og'irligini toping.

### E2. Ikkinchi raund
E1 dan keyingi og'irliklar bilan davom eting. D2 uchun tanlov: (X2, X4, X4, X1). M2 X1 ni noto'g'ri, X2 va X4 ni to'g'ri klassifikatsiya qildi.

- (a) error(M2) ni toping. Nima uchun u E1 dagi error'dan kichik?
- (b) Yangi og'irliklarni toping.
- (c) M2 ning ovoz og'irligini toping. Qaysi model kuchliroq ovoz beradi?

### E3. Ensemble bilan klassifikatsiya
Uchta model yangi X obyektini klassifikatsiya qildi:
```
Model   error   Bashorat
M1      0.1     yes
M2      0.3     no
M3      0.4     no
```
Yordam: ln 9 = 2.197, ln(7/3) = 0.847, ln 1.5 = 0.405, ln 3 = 1.099.

- (a) Har bir modelning ovoz og'irligini toping.
- (b) AdaBoost qaysi sinfni qaytaradi?
- (c) Oddiy ko'pchilik ovozi (bagging kabi) qanday javob berardi?
- (d) M1 ning error'i 0.25 bo'lganida javob o'zgarardimi?

### E4. Nazariy savollar
1. error(Mᵢ) = 0.6 chiqdi. Algoritm nima qiladi va nima uchun?
2. error(Mᵢ) = 0 bo'lsa, formulalarda qanday muammo chiqadi?
3. error(Mᵢ) = 0.5 bo'lgan modelning ovoz og'irligi qancha? Bu nimani anglatadi?
4. Bagging: d = 5 ta yozuvdan qaytarish bilan 5 ta tanlanadi. Ma'lum bir yozuv **hech qachon** tanlanmaslik ehtimoli qancha? d juda katta bo'lsa-chi?

<div style="page-break-before: always"></div>

### Qo'shimcha masalalar: 12-hafta (Cross-entropy, BP isboti, mini-batch)

### K1. Quadratic va cross-entropy: bitta qadam
Bitta neyron: x = 1, y = 1, w = −1, b = −1, η = 0.5.
Yordam: σ(−2) = 0.119, σ(−1.908) = 0.129, σ(−1.119) = 0.246.

- (a) z, a ni toping. Neyron qanchalik adashgan?
- (b) Quadratic cost bilan ∂C/∂b ni hisoblang va w, b ni yangilang. Yangi a qancha?
- (c) Cross-entropy cost bilan xuddi shuni bajaring.
- (d) Qaysi cost bilan neyron to'g'ri javobga tezroq yaqinlashdi va nima uchun?

### K2. Cross-entropy qiymatlari
Bitta misol uchun C = −[y·ln a + (1 − y)·ln(1 − a)] ni hisoblang:

(a) y = 1, a = 0.9; (b) y = 1, a = 0.5; (c) y = 1, a = 0.1; (d) y = 0, a = 0.98.

Yordam: ln 0.9 = −0.105, ln 0.5 = −0.693, ln 0.1 = −2.303, ln 0.02 = −3.912.
Natijalardan qanday xulosa chiqarish mumkin?

### K3. Cross-entropy, ikki misolli batch
Uch kirishli bitta neyron: w = [0.5, −0.5, 0], b = 0.
Misollar: x₁ = (1, 0, 1), y₁ = 1 va x₂ = (0, 1, 1), y₂ = 0.
Yordam: σ(0.5) = 0.622, σ(−0.5) = 0.378, ln 0.622 = −0.475.

- (a) Har bir misol uchun z va a ni toping.
- (b) Cross-entropy cost C ni hisoblang (n = 2).
- (c) ∂C/∂w₁, ∂C/∂w₂, ∂C/∂w₃, ∂C/∂b ni toping.
- (d) Nima uchun ∂C/∂w₃ = 0 va ∂C/∂b = 0 chiqdi?

### K4. 14.2-masaladagi tarmoq uchun δ²
14.2 dagi 1-masala tarmog'ida 1-kirish (x₁ = (0, 0), ¹δ³ = 0.092) uchun:

- (a) ¹δ² ni BP2 bo'yicha hisoblang.
- (b) Nima uchun 2-yashirin neyronning δ si har qanday kirishda 0?
- (c) ∂C/∂w² bu kirish uchun qanday? Nima uchun?

### K5. Isbot savollari
1. BP3 ni isbotlang: ∂C/∂bˡⱼ = δˡⱼ.
2. BP1 isbotida Σₖ (∂C/∂aᴸₖ)(∂aᴸₖ/∂zᴸⱼ) yig'indisidan nima uchun faqat bitta had qoladi?
3. Cross-entropy hosilasida σ'(z) qanday qisqarib ketadi? Bitta qatorda ko'rsating.
4. Quadratic cost bilan chiqish neyroni a ≈ 1, y = 0 holatida nima uchun sekin o'rganadi?

<div style="page-break-before: always"></div>

## 16-bo'lim javoblari

### M1 javobi
**(a)** 1-Mapper: (big,1) (data,1) (big,1) (data,1) (map,1) → 5 juftlik. 2-Mapper: (map,1) (big,1) (data,1) → 3 juftlik. **Jami 8 ta.**

**(b)** 1-mashinada Combine: (big,2) (data,2) (map,1) → 3 juftlik. 2-mashinada hamma kalit bitta, o'zgarmaydi → 3 juftlik. **8 ta o'rniga 6 ta** juftlik tarmoqqa chiqadi (25% kam).

**(c)**
```
big  → [2, 1]   →  big  = 3
data → [2, 1]   →  data = 3
map  → [1, 1]   →  map  = 2
```

### M2 javobi
**(a)**
```
700 / 128 = 5.47 → 6 ta blok (yuqoriga yaxlitlanadi)
5 ta to'liq blok = 5 × 128 = 640 MB, oxirgi blok = 700 − 640 = 60 MB
Nusxalar: 6 × 3 = 18 ta blok nusxasi
Diskda: 700 × 3 = 2100 MB (oxirgi blok to'liq 128 MB joy egallamaydi)
```
**(b)**
```
data: 22 mod 4 = 2 → 2-Reducer
big : 13 mod 4 = 1 → 1-Reducer
map :  8 mod 4 = 0 → 0-Reducer
```

### M3 javobi
**(a)** c_A = 1, c_B = 2, c_C = 1. (1 − d)/|D| = 0.15/3 = 0.05.

**(b)** 1-iteratsiya (hamma r = 0.3333):
```
A ga B (c=2) va C (c=1):  r_A = 0.05 + 0.85·(0.3333/2 + 0.3333) = 0.4750
B ga faqat A (c=1):       r_B = 0.05 + 0.85·0.3333            = 0.3333
C ga faqat B (c=2):       r_C = 0.05 + 0.85·(0.3333/2)        = 0.1917
Yig'indi = 1.0 ✓
```
2-iteratsiya:
```
r_A = 0.05 + 0.85·(0.3333/2 + 0.1917) = 0.05 + 0.85·0.3583 = 0.3546
r_B = 0.05 + 0.85·0.4750              = 0.4538
r_C = 0.05 + 0.85·(0.3333/2)          = 0.1917
```
Barqaror holatda: A ≈ 0.397, B ≈ 0.388, C ≈ 0.215.

**(c)** C ga faqat B link beradi, B esa o'z ovozini ikkiga (A va C ga) bo'ladi. Shuning uchun C ga eng kam ulush keladi.

### M4 javobi
```
J(U1,U2): ∩ = {A,C}   ∪ = {A,B,C,D}     → 2/4 = 0.50
J(U1,U3): ∩ = {B}     ∪ = {A,B,C,E}     → 1/4 = 0.25
J(U2,U3): ∩ = {}      ∪ = {A,B,C,D,E}   → 0/5 = 0
```
U1 ga eng o'xshash odam U2 (0.50). U2 ko'rgan, U1 ko'rmagan film — **D**. U1 ga D tavsiya qilinadi.

### M5 javobi
**1-iteratsiya** (C1 = (2,10), C2 = (5,8), C3 = (1,2)):
```
Nuqta     C1 gacha  C2 gacha  C3 gacha  Klaster
P1(2,10)  0         3.61      8.06      C1
P2(2,5)   5.00      4.24      3.16      C3
P3(8,4)   8.49      5.00      7.28      C2
P4(5,8)   3.61      0         7.21      C2
P5(7,5)   7.07      3.61      6.71      C2
P6(6,4)   7.21      4.12      5.39      C2
P7(1,2)   8.06      7.21      0         C3
P8(4,9)   2.24      1.41      7.62      C2
```
Yangi markazlar:
```
C1 = {P1}                    → (2, 10)
C2 = {P3,P4,P5,P6,P8}        → ((8+5+7+6+4)/5, (4+8+5+4+9)/5) = (6, 6)
C3 = {P2,P7}                 → ((2+1)/2, (5+2)/2)              = (1.5, 3.5)
```
**2-iteratsiya:** P8 (4,9) endi C1 ga yaqinroq: C1 gacha 2.24, C2 gacha 3.61. Qolganlar o'zgarmaydi.
```
C1 = {P1, P8}            → (3, 9.5)
C2 = {P3, P4, P5, P6}    → (6.5, 5.25)
C3 = {P2, P7}            → (1.5, 3.5)
```
**3-iteratsiya:** P4 (5,8) endi C1 ga yaqinroq: C1 gacha 2.50, C2 gacha 3.13.
```
C1 = {P1, P4, P8}        → (11/3, 9) ≈ (3.67, 9)
C2 = {P3, P5, P6}        → (7, 13/3) ≈ (7, 4.33)
C3 = {P2, P7}            → (1.5, 3.5)
```
**4-iteratsiya:** hech bir nuqta klasterini o'zgartirmaydi → **STOP**. Klasterlar 3 marta o'zgardi, 4-iteratsiyada o'zgarish bo'lmaganini tekshirdik.

**Yakuniy klasterlar:** {P1, P4, P8}, {P3, P5, P6}, {P2, P7}.

### M6 javobi
**(a)**
```
C1: Non 5 ✓   Sut 5 ✓   Tuxum 4 ✓   Yog' 2 ✗
L1 = {Non}, {Sut}, {Tuxum}

C2: {Non,Sut} 4 ✓   {Non,Tuxum} 3 ✓   {Sut,Tuxum} 4 ✓
L2 = hammasi uchala juftlik

C3: {Non,Sut,Tuxum} — barcha 2-qism-to'plamlari L2 da ✓ → sanaymiz
    T1, T5, T6 → 3 ✓
L3 = {Non, Sut, Tuxum}
```
Diqqat: Yog' L1 ga kirmagani uchun {Non, Yog'} umuman C2 ga kirmaydi (garchi uning support'i 2 bo'lsa ham).

**(b)** sup({Non,Sut,Tuxum}) = 3:
```
Non ∧ Sut   → Tuxum      3/4 = 75%   ✓ kuchli
Non ∧ Tuxum → Sut        3/3 = 100%  ✓ kuchli
Sut ∧ Tuxum → Non        3/4 = 75%   ✓ kuchli
Non   → Sut ∧ Tuxum      3/5 = 60%   ✗
Sut   → Non ∧ Tuxum      3/5 = 60%   ✗
Tuxum → Non ∧ Sut        3/4 = 75%   ✓ kuchli
```
**(c)** Frequent: Non 5, Sut 5, Tuxum 4, {Non,Sut} 4, {Non,Tuxum} 3, {Sut,Tuxum} 4, {Non,Sut,Tuxum} 3.
```
Non 5          : super-to'plamlari 4, 3, 3 → hech biri 5 emas  → CLOSED
Sut 5          : xuddi shunday                               → CLOSED
Tuxum 4        : {Sut,Tuxum} ham 4                           → closed emas
{Non,Sut} 4    : {Non,Sut,Tuxum} = 3                         → CLOSED
{Non,Tuxum} 3  : {Non,Sut,Tuxum} ham 3                       → closed emas
{Sut,Tuxum} 4  : {Non,Sut,Tuxum} = 3                         → CLOSED
{Non,Sut,Tuxum}: super-to'plami yo'q                         → CLOSED va MAX
```
Closed: {Non}, {Sut}, {Non,Sut}, {Sut,Tuxum}, {Non,Sut,Tuxum}. Max: faqat {Non,Sut,Tuxum}.

### M7 javobi
**(a)** yes = 5, no = 3:
```
Info(D) = −(5/8)·log₂(5/8) − (3/8)·log₂(3/8)
        = 0.625·0.678 + 0.375·1.415 = 0.424 + 0.531 = 0.954
```
**(b)** Ob-havo:
```
sunny   : 3 ta (yes 1, no 2) → Info = (1/3)·1.585 + (2/3)·0.585 = 0.528 + 0.390 = 0.918
overcast: 2 ta (yes 2, no 0) → Info = 0
rain    : 3 ta (yes 2, no 1) → Info = 0.918
Info_ob-havo = (3/8)·0.918 + (2/8)·0 + (3/8)·0.918 = 0.344 + 0.344 = 0.689
Gain(Ob-havo) = 0.954 − 0.689 = 0.266
```
Namlik:
```
high  : 4 ta (yes 2, no 2) → Info = 1
normal: 4 ta (yes 3, no 1) → Info = 0.25·2 + 0.75·0.415 = 0.811
Info_namlik = 0.5·1 + 0.5·0.811 = 0.906
Gain(Namlik) = 0.954 − 0.906 = 0.049
```
**(c)** Gain(Ob-havo) = 0.266 > 0.049 → ildiz **Ob-havo**. overcast shoxi darhol "yes" barg bo'ladi.

### M8 javobi
P = TP + FN = 100, N = FP + TN = 900, All = 1000.
```
Accuracy    = (90 + 870)/1000  = 96%
Error rate  = (30 + 10)/1000   = 4%
Sensitivity = 90/100           = 90%
Specificity = 870/900          = 96.7%
Precision   = 90/(90 + 30)     = 75%
F1          = 2·0.75·0.90/(0.75 + 0.90) = 1.35/1.65 = 0.818
```
**(b)** Bu precision: **75%**. Musbat natija olgan har 4 kishidan 1 tasi aslida sog'lom.

**(c)** Skrining uchun **sensitivity** eng muhim. 10 ta kasal o'tkazib yuborilgan (FN), bu davolanmay qolgan bemorlar. FP bo'lgan 30 kishi esa qo'shimcha tekshiruvdan o'tib, sog'lom ekanini biladi. Accuracy (96%) yaxshi ko'rinadi, lekin ma'lumot nomutanosib bo'lgani uchun u yolg'iz yetarli emas.

### M9 javobi
**(a)** D1 da faqat X5 xato va u bir marta uchraydi: error(M1) = 0.2. Bu 0.5 dan kichik, model qabul qilinadi.

**(b)** error/(1 − error) = 0.2/0.8 = 0.25. To'g'ri klassifikatsiya qilinganlar: X1, X2, X4.
```
Oldin:  X1 0.2   X2 0.2   X3 0.2   X4 0.2   X5 0.2
Keyin:  X1 0.05  X2 0.05  X3 0.2   X4 0.05  X5 0.2     (X3 D1 da yo'q, X5 xato)
Yig'indi = 0.05·3 + 0.2·2 = 0.55
Normallashtirish (0.55 ga bo'lish):
X1 = X2 = X4 = 0.05/0.55 = 1/11 ≈ 0.091
X3 = X5      = 0.2/0.55  = 4/11 ≈ 0.364
Tekshirish: 3/11 + 8/11 = 1 ✓
```
**(c)** log((1 − 0.2)/0.2) = ln 4 = **1.386**. (M1 aniqroq bo'lgani uchun ovozi imtihon misolidagi M1 ning 0.405 ovozidan ancha kuchli.)

### M10 javobi
**(a)**
```
Σx = 15   Σy = 25   Σx² = 1+4+9+16+25 = 55   Σxy = 2+6+15+24+45 = 92   n = 5
55a + 15b = 92     ... (1)
15a +  5b = 25     ... (2)
```
**(b)** (2) ni 3 ga ko'paytiramiz: 45a + 15b = 75. (1) dan ayiramiz: 10a = 17 → **a = 1.7**. (2) ga qo'yamiz: 25.5 + 5b = 25 → **b = −0.1**.

**(c)** y(7) = 1.7·7 − 0.1 = **11.8**.

### M11 javobi
∇C = (2v₁, 6v₂). Boshida C = 4 + 3 = 7.
```
1-qadam: ∇C = (4, 6)       v = (2, 1) − 0.1·(4, 6)       = (1.6, 0.4)
                            C = 2.56 + 0.48   = 3.04
2-qadam: ∇C = (3.2, 2.4)    v = (1.6, 0.4) − 0.1·(3.2, 2.4) = (1.28, 0.16)
                            C = 1.638 + 0.077 = 1.715
```
C har qadamda kamaydi: 7 → 3.04 → 1.715. v₂ tezroq kamayadi, chunki C v₂ bo'yicha tikroq (koeffitsient 3).

### M12 javobi
**(a) Feedforward**
```
z² = w²·a¹ + b² = [0.5·1 + (−1)·0 + 0,  −0.5·1 + 1·0 + 0.5] = [0.5, 0]
a² = σ(z²)      = [0.622, 0.5]
z³ = 1·0.622 + 2·0.5 + (−1) = 0.622
a³ = σ(0.622)   = 0.651
```
**(b)**
```
BP1: δ³ = (a³ − y)·a³·(1 − a³) = (0.651 − 1)·0.651·0.349 = −0.349·0.227 = −0.0794
BP2: (w³)ᵀδ³ = [1·(−0.0794), 2·(−0.0794)] = [−0.0794, −0.1587]
     σ'(z²)  = [0.622·0.378, 0.5·0.5]    = [0.235, 0.25]
     δ²      = [−0.0794·0.235, −0.1587·0.25] = [−0.0187, −0.0397]
```
**(c)**
```
∂C/∂b³ = δ³ = −0.0794
∂C/∂w³ = δ³·(a²)ᵀ = [−0.0794·0.622, −0.0794·0.5] = [−0.0494, −0.0397]
∂C/∂b² = δ² = [−0.0187, −0.0397]
∂C/∂w² = δ²·(a¹)ᵀ = [ −0.0187·1  −0.0187·0 ]   [ −0.0187   0 ]
                    [ −0.0397·1  −0.0397·0 ] = [ −0.0397   0 ]
```
**(d)** (η = 1, ya'ni gradient to'g'ridan-to'g'ri ayiriladi)
```
w³' = [1 + 0.0494, 2 + 0.0397] = [1.049, 2.040]       b³' = −1 + 0.0794 = −0.921
w²' = [  0.519  −1 ]                                   b²' = [0.019, 0.540]
      [ −0.460   1 ]
```
Mantiq tekshiruvi: y = 1, lekin a³ = 0.651, ya'ni chiqish kichik. Shuning uchun barcha δ manfiy va og'irliklar oshdi, keyingi safar a³ kattaroq bo'ladi. a¹₂ = 0 bo'lgani uchun w² ning 2-ustuni o'zgarmadi (BP4: kirish 0 → gradient 0).

### M13 javoblari
1. **Yo'q.** avg(avg(1,2), avg(3)) = 2.25, lekin to'g'ri javob avg(1,2,3) = 2. Combine (yig'indi, son) juftligini chiqarishi kerak, Reducer esa Σyig'indi / Σson ni hisoblaydi.
2. **Downward closure:** agar uning biror 2-qism-to'plami (masalan {A, D}) L2 da bo'lmasa, {A, B, D} ham frequent bo'la olmaydi. Uni sanash shart emas.
3. Accuracy = **99%**, lekin model foydasiz: "ha" sinfidagi birorta ham obyektni topmaydi (sensitivity = 0). Bunday holda recall, precision va F1 ga qaraladi.
4. **Bagging:** modellar parallel va mustaqil o'qitiladi (bootstrap namunalarda), ovozlari teng. **Boosting:** modellar ketma-ket o'qitiladi, har biri oldingisining xatolariga ko'proq e'tibor beradi, ovozlari aniqlikka qarab og'irlanadi.
5. Step funksiya hosilasi deyarli hamma joyda 0, og'irlikni ozgina o'zgartirish chiqishni yo o'zgartirmaydi, yo keskin sakratadi. Sigmoid silliq va differensiallanadi, shuning uchun gradient descent va backprop ishlaydi.
6. Har bir qadam uchun butun ma'lumotni emas, faqat m ta misolni o'qish kerak. Bitta epoxada ko'p marta yangilanadi, shuning uchun tezroq o'rganadi. O'rtacha gradient esa stochastic'ga qaraganda kamroq shovqinli.

<div style="page-break-before: always"></div>

### Qo'shimcha masalalar javoblari: Apriori

### A1 javobi
**(a)** C1 (har bir element qaysi tranzaksiyalarda):
```
A: T4,T6,T7,T9                 = 4 ✓
B: T2,T3,T4,T5,T6,T7,T8,T9     = 8 ✓
C: T2,T3,T4,T5,T7              = 5 ✓
D: T1,T4,T6,T8,T9              = 5 ✓
E: T1,T2,T5,T8,T9              = 5 ✓
L1 = {A}, {B}, {C}, {D}, {E}   (hammasi)
```
**(b)** C2 = C(5,2) = 10 ta juftlik:
```
AB: T4,T6,T7,T9    = 4 ✓      BD: T4,T6,T8,T9    = 4 ✓
AC: T4,T7          = 2 ✗      BE: T2,T5,T8,T9    = 4 ✓
AD: T4,T6,T9       = 3 ✓      CD: T4             = 1 ✗
AE: T9             = 1 ✗      CE: T2,T5          = 2 ✗
BC: T2,T3,T4,T5,T7 = 5 ✓      DE: T1,T8,T9       = 3 ✓
L2 = {AB, AD, BC, BD, BE, DE}
```
**(c)** Self-join: birinchi elementi bir xil juftliklar birlashadi.
```
A guruhi: AB + AD → ABD    tekshiruv: AB ✓  AD ✓  BD ✓        → qoladi
B guruhi: BC + BD → BCD    tekshiruv: BC ✓  BD ✓  CD ✗        → O'CHIRILADI
          BC + BE → BCE    tekshiruv: BC ✓  BE ✓  CE ✗        → O'CHIRILADI
          BD + BE → BDE    tekshiruv: BD ✓  BE ✓  DE ✓        → qoladi
D guruhi: faqat DE, juftlik yo'q
C3 = {ABD, BDE}
```
BCD va BCE bazani o'qimasdan o'chiriladi: ularning qism-to'plami (CD yoki CE) frequent emas, demak downward closure bo'yicha ular ham frequent bo'la olmaydi.

**(d)** 3-skan:
```
ABD: T4, T6, T9 = 3 ✓
BDE: T8, T9     = 2 ✗
L3 = {ABD}
```
C4 tuzib bo'lmaydi → tugadi. Jami frequent: 5 + 6 + 1 = **12 ta**. Sanalgan nomzodlar: 5 + 10 + 2 = **17 ta** (31 tadan).

**(e)** sup(ABD) = 3:
```
A ∧ B → D :  3 / sup(AB)=4 = 75%    ✓
A ∧ D → B :  3 / sup(AD)=3 = 100%   ✓
B ∧ D → A :  3 / sup(BD)=4 = 75%    ✓
A → B ∧ D :  3 / sup(A)=4  = 75%    ✓
B → A ∧ D :  3 / sup(B)=8  = 37.5%  ✗
D → A ∧ B :  3 / sup(D)=5  = 60%    ✗
```
4 ta kuchli qoida.

**(f)**
```
A 4    : AB ham 4                         → closed emas
B 8    : hamma super-to'plamlar < 8       → CLOSED
C 5    : BC ham 5                         → closed emas
D 5    : AD 3, BD 4, DE 3                 → CLOSED
E 5    : BE 4, DE 3                       → CLOSED
AB 4   : ABD 3                            → CLOSED
AD 3   : ABD ham 3                        → closed emas
BC 5   : frequent super-to'plami yo'q     → CLOSED, MAX
BD 4   : ABD 3                            → CLOSED
BE 4   : frequent super-to'plami yo'q     → CLOSED, MAX
DE 3   : frequent super-to'plami yo'q     → CLOSED, MAX
ABD 3  : super-to'plami yo'q              → CLOSED, MAX
```
Max: {BC, BE, DE, ABD}. Closed: {B, D, E, AB, BC, BD, BE, DE, ABD}.
Eslatma: har bir max itemset closed ham bo'ladi, lekin teskarisi to'g'ri emas.

### A2 javobi
**(a)**
```
AB + AC → ABC :  BC ✓           → qoladi
AB + AD → ABD :  BD ✓           → qoladi
AC + AD → ACD :  CD ✗           → o'chadi
BC + BD → BCD :  CD ✗           → o'chadi
CE ning C bilan boshlanadigan jufti yo'q
C3 = {ABC, ABD}
```
**(b)**
```
ABC + ABD → ABCD :  ACD ✓  BCD ✓ (ABC, ABD allaqachon bor)  → qoladi
ACD + ACE → ACDE :  ADE ✗                                    → o'chadi
BCD + BCE → BCDE :  BDE ✗                                    → o'chadi
C4 = {ABCD}
```
Self-join qilinmaydigan juftliklar (masalan ABC + ACD) natijani bermaydi: ularning birinchi ikki elementi bir xil emas. Bu kerakli nomzodni yo'qotmaydi, chunki ABCD baribir ABC + ABD dan hosil bo'ladi.

### A3 javobi
```
Qoida                          support            confidence             natija
1. Laptop → Sichqoncha         150/1000 = 15%     150/200 = 75%          ✓ kuchli
2. Sichqoncha → Laptop         150/1000 = 15%     150/300 = 50%          ✗ (conf kam)
3. Sumka → Laptop               80/1000 = 8%       80/100 = 80%          ✗ (sup kam)
4. Laptop ∧ Sichqoncha → Sumka  60/1000 = 6%       60/150 = 40%          ✗
5. Laptop ∧ Sumka → Sichqoncha  60/1000 = 6%       60/80  = 75%          ✗ (sup kam)
```
Xulosalar: (1) va (2) ning support'i bir xil, confidence'i har xil, chunki maxrajda chap tomon turadi. (3) va (5) ning confidence'i yuqori, lekin kam uchraydi, shuning uchun kuchli emas. Kuchli qoida uchun **ikkala** shart bajarilishi kerak.

### A4 javobi
**(a)**
```
1-Mapper (T1–T5):  ABD faqat T4 da   → <ABD, 1>
                   BDE hech birida   → <BDE, 0>  (yoki umuman chiqarmaydi)
2-Mapper (T6–T9):  ABD: T6, T9       → <ABD, 2>
                   BDE: T8, T9       → <BDE, 2>
```
**(b)** Reducer kalit bo'yicha qo'shadi va min_sup bilan solishtiradi:
```
ABD → [1, 2] → 3 ≥ 3 ✓   → L3 ga kiradi
BDE → [0, 2] → 2 < 3 ✗
```
**(c)** Har bir Mapper bazaning faqat o'z qismini ko'radi. Qaysi itemsetlarni sanashni bilishi uchun nomzodlar ro'yxati hammaga yuboriladi. Nomzodlar soni kichik, baza esa katta, shuning uchun ro'yxatni yuborish arzon, bazani ko'chirish esa qimmat bo'lardi.

<div style="page-break-before: always"></div>

### Qo'shimcha masalalar javoblari: Back Propagation

### B1 javobi
**(a)** 1-qadam:
```
z = w·x + b = 0.6 + 0.9 = 1.5
a = σ(1.5) = 0.818
δ = (a − y)·a·(1 − a) = 0.818 · 0.818 · 0.182 = 0.122
∂C/∂w = x·δ = 0.122       ∂C/∂b = δ = 0.122
w = 0.6 − 0.122 = 0.478    b = 0.9 − 0.122 = 0.778
```
**(b)** 2-qadam:
```
z = 0.478 + 0.778 = 1.256
a = σ(1.256) = 0.778
δ = 0.778 · 0.778 · 0.222 = 0.134
w = 0.478 − 0.134 = 0.344    b = 0.778 − 0.134 = 0.644
```
**(c)** Chiqish 0.818 → 0.778 ga kamaydi, y = 0 ga yaqinlashyapti ✓. Qadam kichik, chunki a 1 ga yaqin bo'lganda σ'(z) = a(1 − a) kichik (0.149, keyin 0.173). Neyron "to'yingan" holatdan sekin chiqadi.

### B2 javobi
**(a)**
```
z² = w²·a¹ + b²:
  1-qator: 1·1 + (−1)·1 + 0     = 0
  2-qator: 0.5·1 + 0.5·1 − 1    = 0
  3-qator: −1·1 + 0·1 + 1       = 0
z² = [0, 0, 0]   →   a² = [0.5, 0.5, 0.5]
z³ = 1·0.5 − 2·0.5 + 1·0.5 + 0 = 0   →   a³ = 0.5
```
**(b)**
```
δ³ = (0.5 − 0) · 0.5 · 0.5 = 0.125
(w³)ᵀδ³ = [1·0.125, −2·0.125, 1·0.125] = [0.125, −0.25, 0.125]
σ'(z²)  = [0.25, 0.25, 0.25]
δ²      = [0.03125, −0.0625, 0.03125]
```
**(c)**
```
∂C/∂b³ = 0.125           ∂C/∂w³ = δ³·(a²)ᵀ = [0.0625, 0.0625, 0.0625]
∂C/∂b² = δ²              ∂C/∂w² = δ²·(a¹)ᵀ = [  0.03125   0.03125 ]
                                             [ −0.0625   −0.0625  ]
                                             [  0.03125   0.03125 ]
Yangilash (η = 0.5):
w³' = [0.969, −2.031, 0.969]            b³' = −0.0625
w²' = [  0.984  −1.016 ]                b²' = [−0.016, −0.969, 0.984]
      [  0.531   0.531 ]
      [ −1.016  −0.016 ]
```
**(d)** BP2 da δ³ yashirin neyronlarga w³ og'irliklari orqali tarqaladi. 2-neyronning chiqish og'irligi −2: moduli 2 barobar katta va ishorasi manfiy. Barcha σ'(z²) bir xil (0.25) bo'lgani uchun farq faqat og'irlikdan keladi.

### B3 javobi
**(a)**
```
z² = [1·0 + 2·1 − 2,  −1·0 + 0·1 + 1] = [0, 1]        a² = [0.5, 0.731]
z³ = [1·0.5 + 1·0.731,  −1·0.5 + 1·0.731] = [1.231, 0.231]
a³ = [0.774, 0.557]
C  = ½·((1 − 0.774)² + (0 − 0.557)²) = ½·(0.051 + 0.311) = 0.181
```
**(b)**
```
BP1: δ³₁ = (0.774 − 1)·0.774·0.226 = −0.0395
     δ³₂ = (0.557 − 0)·0.557·0.443 =  0.1375
δ³ = [−0.0395, 0.1375]

BP2: (w³)ᵀδ³ = [ 1·(−0.0395) + (−1)·0.1375,  1·(−0.0395) + 1·0.1375 ] = [−0.177, 0.098]
     σ'(z²)  = [0.5·0.5, 0.731·0.269] = [0.25, 0.197]
     δ²      = [−0.177·0.25, 0.098·0.197] = [−0.0443, 0.0193]
```
(w³)ᵀ da w³ ning **ustuni** olinadi: 1-yashirin neyron uchun w³₁₁ = 1 va w³₂₁ = −1.

**(c)**
```
∂C/∂w³ = δ³·(a²)ᵀ = [ −0.0395·0.5   −0.0395·0.731 ]   [ −0.0198  −0.0289 ]
                    [  0.1375·0.5    0.1375·0.731 ] = [  0.0688   0.1005 ]

∂C/∂w² = δ²·(a¹)ᵀ = [ −0.0443·0   −0.0443·1 ]   [ 0  −0.0443 ]
                    [  0.0193·0    0.0193·1 ] = [ 0   0.0193 ]
```
**(d)** a¹₁ = 0. BP4 bo'yicha ∂C/∂w²ⱼ₁ = a¹₁·δ²ⱼ = 0. Bu kirish chiqishga hech qanday ta'sir qilmagan, shuning uchun uning og'irliklari "aybdor" emas.

### B4 javobi
**(a)**
```
1-misol (x = 0, y = 1):
  z² = [0, 0]      a² = [0.5, 0.5]
  z³ = 0.5 + 0.5 − 1 = 0     a³ = 0.5
  δ³ = (0.5 − 1)·0.25 = −0.125
  δ² = [1·(−0.125)·0.25, 1·(−0.125)·0.25] = [−0.03125, −0.03125]

2-misol (x = 2, y = 0):
  z² = [2, −2]     a² = [0.881, 0.119]
  z³ = 0.881 + 0.119 − 1 = 0     a³ = 0.5
  δ³ = (0.5 − 0)·0.25 = 0.125
  σ'(z²) = [0.881·0.119, 0.119·0.881] = [0.105, 0.105]
  δ² = [0.125·0.105, 0.125·0.105] = [0.0131, 0.0131]
```
**(b)**
```
                 1-misol              2-misol              o'rtacha
∂C/∂w³         [−0.0625, −0.0625]   [0.110, 0.0149]      [0.0238, −0.0238]
∂C/∂b³          −0.125               0.125                0
∂C/∂w²         [0, 0]ᵀ              [0.0262, 0.0262]ᵀ    [0.0131, 0.0131]ᵀ
∂C/∂b²         [−0.0313, −0.0313]   [0.0131, 0.0131]     [−0.0091, −0.0091]
```
(1-misolda x = 0, shuning uchun ∂C/∂w² = 0.)

**(c)**
```
w³' = [1 − 0.0238, 1 + 0.0238] = [0.976, 1.024]       b³' = −1 − 0 = −1
w²' = [1 − 0.0131, −1 − 0.0131]ᵀ = [0.987, −1.013]ᵀ   b²' = [0.009, 0.009]
```
b³ o'zgarmadi, chunki ikki misolning xatolari teng va qarama-qarshi: biri "oshir" (−0.125), ikkinchisi "kamaytir" (+0.125) deydi. O'rtacha 0. Mini-batch'ning ma'nosi aynan shu: yangilash bitta misolga emas, butun batch'ga moslashadi.

### B5 javoblari
1. w² — 30 × 784, b² — 30, w³ — 10 × 30, b³ — 10. Jami: 23 520 + 30 + 300 + 10 = **23 860** parametr.
2. σ(10) ≈ 0.99995, σ'(10) = σ(1 − σ) ≈ 0.000045. δ = (a − y)·σ'(z) juda kichik bo'ladi, hatto a noto'g'ri bo'lsa ham. Neyron deyarli o'rganmaydi ("to'yinish", learning slowdown).
3. a³ − y > 0 va σ' > 0, demak δ³ > 0. b³' = b³ − η·δ³ → b³ **kamayadi**, shuning uchun keyingi safar a³ kichikroq bo'ladi.
4. Yo'q. BP4: ∂C/∂w²ⱼₖ = a¹ₖ·δ²ⱼ = 0·δ²ⱼ = 0.
5. Oldinga yurishda wˡ⁺¹ⱼₖ k-neyrondan j-neyronga uzatadi. Orqaga yurishda xato teskari yo'nalishda, j dan k ga ketadi. Transponirlash qator va ustunlarni almashtiradi, shuning uchun har bir k-neyron o'zidan chiqqan barcha og'irliklar bo'yicha δ larni yig'adi.

### B6 javobi
1-xato: ∂C/∂w³ uchun **a²** (w³ ga kiradigan qatlam) kerak, a¹ emas:
```
∂C/∂w³ = δ³·(a²)ᵀ = 0.125 · [0.5, 0.5, 0.5] = [0.0625, 0.0625, 0.0625]
```
2-xato: BP2 da **⊙ σ'(z²)** ko'paytmasi unutilgan:
```
δ² = ((w³)ᵀδ³) ⊙ σ'(z²) = [0.125, −0.25, 0.125] ⊙ [0.25, 0.25, 0.25]
   = [0.03125, −0.0625, 0.03125]
```

<div style="page-break-before: always"></div>

### Qo'shimcha masalalar javoblari: Decision Tree

### D1 javobi
**(a)** yes = 6, no = 4:
```
Info(D) = −0.6·log₂0.6 − 0.4·log₂0.4 = 0.6·0.737 + 0.4·1.322 = 0.442 + 0.529 = 0.971
```
**(b)** Daromad:
```
past  : 3 ta (yes 1, no 2) → Info = (1/3)·1.585 + (2/3)·0.585 = 0.918
o'rta : 4 ta (yes 2, no 2) → Info = 1
yuqori: 3 ta (yes 3, no 0) → Info = 0
Info_daromad = 0.3·0.918 + 0.4·1 + 0.3·0 = 0.275 + 0.400 = 0.675
Gain(Daromad) = 0.971 − 0.675 = 0.296
```
Ish:
```
bor : 6 ta (yes 5, no 1) → Info = (5/6)·0.263 + (1/6)·2.585 = 0.219 + 0.431 = 0.650
yo'q: 4 ta (yes 1, no 3) → Info = 0.25·2 + 0.75·0.415 = 0.811
Info_ish = 0.6·0.650 + 0.4·0.811 = 0.390 + 0.325 = 0.715
Gain(Ish) = 0.971 − 0.715 = 0.256
```
Kredit tarixi:
```
yaxshi: 5 ta (yes 4, no 1) → Info = 0.8·0.322 + 0.2·2.322 = 0.258 + 0.464 = 0.722
yomon : 5 ta (yes 2, no 3) → Info = 0.971
Info_tarix = 0.5·0.722 + 0.5·0.971 = 0.846
Gain(Tarix) = 0.971 − 0.846 = 0.125
```
Ildiz: **Daromad** (0.296 > 0.256 > 0.125). Ish ham yaqin turibdi, shuning uchun hisobni diqqat bilan bajarish kerak.

**(c)**
**yuqori** (3 yes, 0 no) → barg **yes**.

**o'rta** (2 yes, 2 no, Info = 1):
```
Ish:   bor → (2 yes, 0 no), yo'q → (0 yes, 2 no)   → Info_ish = 0   → Gain = 1.000
Tarix: yaxshi → (1, 1), yomon → (1, 1)           → Info = 1       → Gain = 0
```
→ **Ish** tanlanadi.

**past** (1 yes, 2 no, Info = 0.918):
```
Ish:   bor → (1, 1), yo'q → (0, 1)    → Info_ish = 2/3 = 0.667  → Gain = 0.252
Tarix: yaxshi → (1, 0), yomon → (0, 2) → Info = 0               → Gain = 0.918
```
→ **Kredit tarixi** tanlanadi. Yakuniy daraxt:
```
                      Daromad?
          ┌──────────────┼──────────────┐
        past           o'rta          yuqori
          │              │              │
     Kredit tarixi?     Ish?           YES
       ┌────┴────┐    ┌───┴───┐
    yaxshi    yomon   bor    yo'q
      YES       NO    YES     NO
```
**(d)**
```
IF Daromad = yuqori                          THEN yes
IF Daromad = o'rta AND Ish = bor             THEN yes
IF Daromad = o'rta AND Ish = yo'q            THEN no
IF Daromad = past  AND Tarix = yaxshi        THEN yes
IF Daromad = past  AND Tarix = yomon         THEN no
```
Har bir qoida ildizdan bitta bargacha bo'lgan yo'l.

### D2 javobi
```
(8, 0)    : 0
(7, 1)    : (7/8)·0.193 + (1/8)·3 = 0.169 + 0.375 = 0.544
(6, 2)    : 0.75·0.415 + 0.25·2 = 0.311 + 0.5   = 0.811
(1, 3)    : (6, 2) bilan bir xil nisbat (1:3)     = 0.811
(4, 4)    : 1
(2, 2, 2) : 3 · (1/3)·1.585                      = 1.585
```
Tartib: (8,0) < (7,1) < (6,2) = (1,3) < (4,4) < (2,2,2).
Ikki sinfda entropiya maksimumi 1, uch sinfda log₂3 = 1.585. Entropiya qaysi sinf ko'pligiga emas, faqat nisbatga bog'liq: (6,2) va (2,6) bir xil.

### D3 javobi
**(a)**
```
A: past → Tarix = yaxshi → yes     (haqiqiy yes)  ✓
B: o'rta → Ish = yo'q   → no      (haqiqiy no)   ✓
C: yuqori               → yes     (haqiqiy yes)  ✓
D: o'rta → Ish = bor    → yes     (haqiqiy no)   ✗
```
**(b)**
```
                  Bashorat yes   Bashorat no
Haqiqiy yes       TP = 2         FN = 0
Haqiqiy no        FP = 1         TN = 1
```
**(c)** Accuracy = 3/4 = 75%, Precision = 2/(2 + 1) = 66.7%, Recall = 2/(2 + 0) = 100%.

### D4 javoblari
1. Har bir ID qiymatida bitta yozuv bor, uning entropiyasi 0. Demak Info_ID(D) = 0 va **Gain(ID) = Info(D) = 0.971**, ya'ni eng katta gain. Lekin bu daraxt yangi mijozlar uchun hech narsa bashorat qila olmaydi: u faqat training ma'lumotini yodlab olgan (overfitting). Shuning uchun ID kabi atributlar oldindan olib tashlanadi.
2. **Ko'pchilik ovozi (majority voting):** barg "yes" bo'ladi.
3. Gain = 0: atribut bo'yicha bo'lish noaniqlikni umuman kamaytirmadi, har bir qism-to'plamdagi sinf nisbatlari ota-tugun bilan bir xil. Gain = Info(D): bo'lgandan keyin har bir qism-to'plam to'liq toza (masalan, D1 dagi o'rta shoxida Ish atributi, Gain = 1 = Info).

### Qo'shimcha masalalar javoblari: AdaBoost

### E1 javobi
**(a)** D1 da faqat X4 xato va u bir marta uchraydi: **error(M1) = 0.25**.

**(b)** error/(1 − error) = 0.25/0.75 = 1/3.
```
X1: to'g'ri → 0.25 · 1/3 = 0.0833
X2: D1 da yo'q → 0.25
X3: to'g'ri → 0.0833
X4: xato    → 0.25
Yig'indi = 0.0833 + 0.25 + 0.0833 + 0.25 = 0.6667
Normallashtirish:
X1 = X3 = 0.0833 / 0.6667 = 0.125
X2 = X4 = 0.25 / 0.6667   = 0.375
Tekshirish: 0.125 + 0.375 + 0.125 + 0.375 = 1 ✓
```
X1 ikki marta tanlangan, lekin uning og'irligi **bir marta** ko'paytiriladi. Og'irlik har bir asl yozuvga tegishli, D1 dagi nusxalar soniga emas. (Error hisoblashda esa takrorlangan nusxa hisobga olinadi. Ma'ruzadagi imtihon masalasida X3 ikki marta xato bo'lgani uchun error = 0.4 chiqqan edi.)

**(c)** ln((1 − 0.25)/0.25) = ln 3 = **1.099**.

### E2 javobi
**(a)** Faqat X1 xato: **error(M2) = w(X1) = 0.125**. U kichikroq, chunki X1 ning og'irligi E1 dan keyin 0.125 gacha kamaygan edi (X1 oldingi raundda to'g'ri edi). M2 og'irligi katta bo'lgan X2 va X4 ni to'g'ri topgan.

**(b)** error/(1 − error) = 0.125/0.875 = 1/7.
```
X1: xato         → 0.125
X2: to'g'ri      → 0.375 / 7 = 0.0536
X3: D2 da yo'q   → 0.125
X4: to'g'ri      → 0.0536
Yig'indi = 0.125 + 0.0536 + 0.125 + 0.0536 = 0.3571
Normallashtirish:
X1 = X3 = 0.125 / 0.3571  = 0.35
X2 = X4 = 0.0536 / 0.3571 = 0.15
```
Endi og'irlik X1 va X3 ga ko'chdi. Keyingi model ularga ko'proq e'tibor beradi.

**(c)** ln((1 − 0.125)/0.125) = ln 7 = **1.946**. M2 ning ovozi M1 nikidan (1.099) kuchliroq.

### E3 javobi
**(a)**
```
M1: ln(0.9/0.1) = ln 9       = 2.197
M2: ln(0.7/0.3) = ln(7/3)    = 0.847
M3: ln(0.6/0.4) = ln 1.5     = 0.405
```
**(b)**
```
yes: 2.197
no : 0.847 + 0.405 = 1.252
2.197 > 1.252 → AdaBoost javobi: YES
```
**(c)** Oddiy ko'pchilik: 1 ta yes, 2 ta no → **NO**. Ikki usul har xil javob berdi: AdaBoost eng aniq modelga ko'proq ishonadi.

**(d)** M1 error = 0.25 → ovoz = ln 3 = 1.099 < 1.252 → javob **NO** ga o'zgarardi.

### E4 javoblari
1. Model tashlab yuboriladi: Dᵢ qaytadan tanlanadi va yangi Mᵢ o'qitiladi (algoritmning 6–7-qadami). error > 0.5 bo'lgan model tasodifiy taxmindan ham yomon. Bundan tashqari error/(1 − error) > 1 bo'lib, to'g'ri yozuvlarning og'irligi oshib ketardi.
2. error/(1 − error) = 0, ya'ni to'g'ri yozuvlarning og'irligi 0 ga tushadi. Ovoz og'irligi log((1 − 0)/0) = log(∞), aniqlanmagan. Amalda bunday holatda kichik son qo'shiladi yoki algoritm to'xtatiladi.
3. log(0.5/0.5) = log 1 = **0**. Model tanga tashlash bilan bir xil, ovozi hisobga olinmaydi.
4. Bitta tanlovda ma'lum yozuv tushmaslik ehtimoli 1 − 1/5 = 0.8. 5 ta tanlovda: 0.8⁵ = **0.328**. Demak yozuvning bootstrap namunaga tushish ehtimoli ≈ 67%. d juda katta bo'lsa (1 − 1/d)^d → 1/e ≈ 0.368, ya'ni har bir bootstrap'ga asl yozuvlarning ≈ **63.2%** i tushadi.

<div style="page-break-before: always"></div>

### Qo'shimcha masalalar javoblari: 12-hafta

### K1 javobi
**(a)** z = −1·1 − 1 = −2, a = σ(−2) = 0.119. Kerakli javob 1, neyron 0.119 deyapti, ya'ni qattiq adashgan.

**(b) Quadratic:**
```
σ'(z) = 0.119·0.881 = 0.105
∂C/∂b = (a − y)·σ'(z) = (0.119 − 1)·0.105 = −0.881·0.105 = −0.092
∂C/∂w = x·(−0.092)  = −0.092
w = −1 + 0.5·0.092 = −0.954     b = −0.954
yangi z = −1.908  →  a = 0.129
```
**(c) Cross-entropy:**
```
∂C/∂b = a − y = 0.119 − 1 = −0.881
∂C/∂w = x·(a − y) = −0.881
w = −1 + 0.5·0.881 = −0.560     b = −0.560
yangi z = −1.119  →  a = 0.246
```
**(d)** Cross-entropy bilan a bir qadamda 0.119 → 0.246 ga ko'tarildi, quadratic bilan esa faqat 0.129 ga. Quadratic gradientda σ'(z) = 0.105 ko'paytuvchisi bor va u gradientni ~10 barobar kichraytiradi. Cross-entropy'da bu ko'paytuvchi qisqarib ketadi.

### K2 javobi
```
(a) y = 1, a = 0.9 :  −ln 0.9 = 0.105
(b) y = 1, a = 0.5 :  −ln 0.5 = 0.693
(c) y = 1, a = 0.1 :  −ln 0.1 = 2.303
(d) y = 0, a = 0.98:  −ln(1 − 0.98) = −ln 0.02 = 3.912
```
Xulosa: to'g'ri javobga yaqin bo'lsa cost 0 ga yaqin. Model ishonch bilan noto'g'ri javob bersa (c, d), cost juda katta bo'ladi. Cross-entropy "ishonchli xato"ni qattiq jazolaydi, shuning uchun model undan tez qutuladi.

### K3 javobi
**(a)**
```
x₁: z = 0.5·1 − 0.5·0 + 0·1 + 0 =  0.5   →  a = 0.622
x₂: z = 0.5·0 − 0.5·1 + 0·1 + 0 = −0.5   →  a = 0.378
```
**(b)**
```
x₁ (y = 1): −ln 0.622        = 0.475
x₂ (y = 0): −ln(1 − 0.378)   = −ln 0.622 = 0.475
C = (0.475 + 0.475)/2 = 0.475
```
**(c)** ∂C/∂wⱼ = (1/n)·Σ xⱼ·(a − y). Xatolar: x₁ uchun 0.622 − 1 = −0.378, x₂ uchun 0.378 − 0 = 0.378.
```
∂C/∂w₁ = (1·(−0.378) + 0·0.378)/2 = −0.189
∂C/∂w₂ = (0·(−0.378) + 1·0.378)/2 =  0.189
∂C/∂w₃ = (1·(−0.378) + 1·0.378)/2 =  0
∂C/∂b  = (−0.378 + 0.378)/2       =  0
```
**(d)** 3-kirish ikkala misolda ham 1. Ikki misolning xatolari teng va qarama-qarshi ishorali: birinchisi "oshir", ikkinchisi "kamaytir" deydi. O'rtacha 0. Bias ham xuddi shunday, chunki u har doim 1 ga ko'paytiriladigan kirishga o'xshaydi.

### K4 javobi
**(a)** z²(x₁) = [−1, 0, 1], σ'(z²) = [0.269·0.731, 0.5·0.5, 0.731·0.269] = [0.197, 0.25, 0.197].
```
(w³)ᵀ·¹δ³ = [1·0.092, 0·0.092, −1·0.092] = [0.092, 0, −0.092]
¹δ² = [0.092·0.197, 0·0.25, −0.092·0.197] = [0.018, 0, −0.018]
```
**(b)** BP2 da δ²₂ = w³₁₂·δ³·σ'(z²₂), w³₁₂ = 0. 2-yashirin neyron chiqishga umuman ulanmagan, shuning uchun u xatoga hech qanday hissa qo'shmaydi.

**(c)** ∂C/∂w² = δ²·(a¹)ᵀ, a¹ = x₁ = (0, 0). Shuning uchun bu kirish uchun ∂C/∂w² = 0 (3 × 2 nol matritsa). Kirish 0 bo'lsa, unga ulangan og'irliklar o'zgarmaydi (BP4). Bias'lar esa o'zgaradi: ∂C/∂b² = ¹δ² = [0.018, 0, −0.018].

### K5 javoblari
1. ∂C/∂bˡⱼ = Σₖ (∂C/∂zˡₖ)(∂zˡₖ/∂bˡⱼ). zˡₖ = Σₕ wˡₖₕaˡ⁻¹ₕ + bˡₖ, shuning uchun ∂zˡₖ/∂bˡⱼ = 1 (agar k = j), aks holda 0. Yig'indidan faqat k = j qoladi: ∂C/∂bˡⱼ = ∂C/∂zˡⱼ = δˡⱼ.
2. aᴸₖ = σ(zᴸₖ) faqat o'z zᴸₖ siga bog'liq. k ≠ j bo'lsa, zᴸⱼ o'zgarganda aᴸₖ o'zgarmaydi, ya'ni ∂aᴸₖ/∂zᴸⱼ = 0.
3. Qavs ichidagi ifoda umumiy maxrajga keltiriladi: y/σ − (1 − y)/(1 − σ) = (y − σ)/(σ(1 − σ)). Uni σ'(z) = σ(1 − σ) ga ko'paytirsak, maxraj qisqaradi va faqat (y − σ) qoladi. Minus ishora bilan (σ(z) − y) chiqadi.
4. ∂C/∂w = (a − y)·σ'(z)·x. a ≈ 1 bo'lsa σ'(z) = a(1 − a) ≈ 0, shuning uchun xato (a − y ≈ 1) katta bo'lsa ham gradient deyarli 0 bo'ladi.

<div style="page-break-before: always"></div>

## 17. Uy vazifalari yechimlari (HW1, HW2)

Bu bo'limda ikkala uy vazifasining har bir savoliga qadamma-qadam yechim berilgan. Raqamlar kompyuterda tekshirilgan. Savollar uy vazifasidagi tartib va harflar bilan berilgan, shuning uchun o'z javobingizni bandma-band solishtirish oson. Har bir yechim oldida qo'llanmaning tegishli bo'limi ko'rsatilgan.

> **Maslahat:** avval savolni o'zingiz yechib ko'ring, keyin javobga qarang. Uy vazifasi imtihon formatida tuzilgan (90 daqiqa, kalkulyator ruxsat etilgan), shuning uchun u eng yaxshi mashq.

### HW1

### HW1-1. Frequent Pattern Mining [37 ball] (7-bo'lim)
```
T0 = {A, B, C, D}       T2 = {A, E, D}
T1 = {A, C, E, D}       T3 = {A, B, C, E, D}
min_sup = 70%, min_conf = 80%
```
4 ta tranzaksiya, demak support count ≥ 4 × 0.7 = 2.8, ya'ni **kamida 3**.

**(a) Frequent 1-itemsets**
```
A: T0,T1,T2,T3 = 4 ✓    B: T0,T3 = 2 ✗    C: T0,T1,T3 = 3 ✓
D: T0,T1,T2,T3 = 4 ✓    E: T1,T2,T3 = 3 ✓
```
Frequent 1-itemsets: **{A}, {C}, {D}, {E}**

**(b) 2-itemsets: self-join va nomzodlar.** L1 dagi 4 ta elementdan barcha juftliklar:
```
Self-join natijasi : {A,C}, {A,D}, {A,E}, {C,D}, {C,E}, {D,E}
Nomzodlar (C2)     : {A,C}, {A,D}, {A,E}, {C,D}, {C,E}, {D,E}
```
k = 2 da pruning hech narsani o'chirmaydi: har bir juftlikning 1-qism-to'plamlari L1 da bor. Shuning uchun ikkala ro'yxat bir xil.

**(c) Frequent 2-itemsets**
```
{A,C}: T0,T1,T3    = 3 ✓       {C,D}: T0,T1,T3 = 3 ✓
{A,D}: T0,T1,T2,T3 = 4 ✓       {C,E}: T1,T3    = 2 ✗
{A,E}: T1,T2,T3    = 3 ✓       {D,E}: T1,T2,T3 = 3 ✓
```
Frequent 2-itemsets: **{A,C}, {A,D}, {A,E}, {C,D}, {D,E}**

**(d) 3-itemsets.** Self-join: birinchi elementi bir xil juftliklar birlashadi.
```
A guruhi: {A,C}+{A,D} → {A,C,D};  {A,C}+{A,E} → {A,C,E};  {A,D}+{A,E} → {A,D,E}
C guruhi: faqat {C,D}, juftlik yo'q.   D guruhi: faqat {D,E}.
Self-join natijasi: {A,C,D}, {A,C,E}, {A,D,E}

Pruning:
{A,C,D}: AC ✓ AD ✓ CD ✓   → qoladi
{A,C,E}: AC ✓ AE ✓ CE ✗   → o'chiriladi
{A,D,E}: AD ✓ AE ✓ DE ✓   → qoladi
Nomzodlar (C3): {A,C,D}, {A,D,E}

Sanash: {A,C,D}: T0,T1,T3 = 3 ✓    {A,D,E}: T1,T2,T3 = 3 ✓
Frequent 3-itemsets: {A,C,D}, {A,D,E}
```
C4: {A,C,D} + {A,D,E} birinchi ikki elementi (AC va AD) bir xil emas, birlashmaydi. Algoritm tugadi.

**(e) Barcha kuchli qoidalar (support, confidence).** Support = count(X ∪ Y)/4, confidence = count(X ∪ Y)/count(X). Faqat confidence ≥ 80% bo'lganlari olinadi.
```
2-itemsetlardan:
Rule1 : {C} → {A},     75%,  3/3 = 100%
Rule2 : {A} → {D},    100%,  4/4 = 100%
Rule3 : {D} → {A},    100%,  4/4 = 100%
Rule4 : {E} → {A},     75%,  3/3 = 100%
Rule5 : {C} → {D},     75%,  3/3 = 100%
Rule6 : {E} → {D},     75%,  3/3 = 100%
{A,C,D} dan:
Rule7 : {C} → {A,D},   75%,  3/3 = 100%
Rule8 : {A,C} → {D},   75%,  3/3 = 100%
Rule9 : {C,D} → {A},   75%,  3/3 = 100%
{A,D,E} dan:
Rule10: {E} → {A,D},   75%,  3/3 = 100%
Rule11: {A,E} → {D},   75%,  3/3 = 100%
Rule12: {D,E} → {A},   75%,  3/3 = 100%
```
O'tmagan qoidalar (confidence 3/4 = 75% < 80%): A → C, A → E, D → C, D → E, A → CD, D → AC, AD → C, A → DE, D → AE, AD → E. Ularni ham yozib, nima uchun o'tmaganini ko'rsatish qisman ball olishga yordam beradi.

### HW1-2. Inverted Index va PageRank [25 ball] (2.3, 2.4-bo'limlar)
```
D0: BTS BLACK PINK MUSIC AWARD      D0 → D2
D1: BLACK PINK COLOR                D1 → D0, D3
D2: SONG BLACK PINK                 D2 → D0, D1
D3: MUSIC BTS                       D3 → D2
```
**(a) Mapper'lar (Inverted Index)**: har bir so'z uchun <so'z, hujjat>:
```
M0 = <BTS, D0>, <BLACK, D0>, <PINK, D0>, <MUSIC, D0>, <AWARD, D0>
M1 = <BLACK, D1>, <PINK, D1>, <COLOR, D1>
M2 = <SONG, D2>, <BLACK, D2>, <PINK, D2>
M3 = <MUSIC, D3>, <BTS, D3>
```
**(b) Reducer'lar**: R0 'A'–'J' harfi bilan boshlanadigan kalitlarni, R1 qolganlarini oladi.
```
R0 = <AWARD, (D0)>, <BLACK, (D0, D1, D2)>, <BTS, (D0, D3)>, <COLOR, (D1)>
R1 = <MUSIC, (D0, D3)>, <PINK, (D0, D1, D2)>, <SONG, (D2)>
```
**(c) PageRank Mapper'lari** (boshlang'ich r = 10, d faqat Reducer'da ishlatiladi). Har bir hujjat o'z PageRank'ini chiquvchi linklari soniga bo'lib tarqatadi:
```
M0 = <D2, 10/1 = 10.0>
M1 = <D0, 10/2 = 5.0>, <D3, 5.0>
M2 = <D0, 5.0>, <D1, 5.0>
M3 = <D2, 10.0>
```
**(d) PageRank Reducer'lari**: r = 0.8 × (kelgan qiymatlar yig'indisi). Ikkinchi qism (1 − d)/|D| e'tiborga olinmaydi.
```
R0 = <D0, 0.8 × (5.0 + 5.0)   = 8.0>
R1 = <D1, 0.8 × 5.0           = 4.0>
R2 = <D2, 0.8 × (10.0 + 10.0) = 16.0>
R3 = <D3, 0.8 × 5.0           = 4.0>
```
**(e) Ikkinchi MapReduce sikli** (yangi qiymatlar bilan):
```
M0 = <D2, 8.0>
M1 = <D0, 4.0/2 = 2.0>, <D3, 2.0>
M2 = <D0, 16.0/2 = 8.0>, <D1, 8.0>
M3 = <D2, 4.0>

R0 = <D0, 0.8 × (2.0 + 8.0) = 8.0>
R1 = <D1, 0.8 × 8.0         = 6.4>
R2 = <D2, 0.8 × (8.0 + 4.0) = 9.6>
R3 = <D3, 0.8 × 2.0         = 1.6>
```
Diqqat: ikkinchi qism tashlab yuborilgani uchun PageRank'lar yig'indisi har siklda kamayadi (40 → 32 → 25.6). Masala shartida shunday deyilgan, bu xato emas.

**(f) "BLACK PINK" qidiruvi.** Inverted index'dan: BLACK → (D0, D1, D2), PINK → (D0, D1, D2). Kesishmasi: D0, D1, D2. PageRank bo'yicha kamayish tartibida:
```
D2 (9.6)  →  D0 (8.0)  →  D1 (6.4)
```
D3 ko'rsatilmaydi, chunki unda bu so'zlar yo'q.

### HW1-3. Tavsiya tizimi [7 ball] (4-bo'lim)
C5 = {M4, M5, M6}
```
(a) Jaccard(C5, C1) = |{M4,M6}|       / |{M1,M4,M5,M6}|    = 2/4 = 0.50
    Jaccard(C5, C2) = |{M5,M6}|       / |{M2,M3,M4,M5,M6}| = 2/5 = 0.40
    Jaccard(C5, C3) = |{M4,M5,M6}|    / |{M2,M4,M5,M6}|    = 3/4 = 0.75
    Jaccard(C5, C4) = |{M4,M5,M6}|    / |{M1,M4,M5,M6}|    = 3/4 = 0.75
    Jaccard(C5, C6) = |{M4,M5,M6}|    / |{M3,M4,M5,M6}|    = 3/4 = 0.75
```
**(b)** Eng o'xshash 3 kishi: **C3, C4, C6** (har biri 0.75). Ular ko'rgan, C5 ko'rmagan filmlar: C3 → M2, C4 → M1, C6 → M3.
Tavsiya ro'yxati: **{M1, M2, M3}**

### HW1-4. Decision Tree [15 ball] (9-bo'lim)
```
RID  age          income   student  credit     buys_computer
1    youth        high     no       fair       no
2    youth        high     no       excellent  no
3    middle_aged  high     no       fair       yes
4    senior       medium   no       fair       yes
5    senior       low      yes      fair       yes
6    senior       low      yes      excellent  no
7    middle_aged  low      yes      excellent  yes
8    youth        medium   no       fair       no
```
Jadvaldagi log₂ qiymatlar: log₂2 = 1, log₂3 = 1.6, log₂8 = 3.

**(a)** yes = 4, no = 4:
```
Info(D) = −(4/8)·log₂(4/8) − (4/8)·log₂(4/8) = 0.5·1 + 0.5·1 = 1
```
**(b)** Avval 3 ta yozuvli (2 ta bir sinf, 1 ta boshqa sinf) guruh entropiyasi:
```
Info(2,1) = −(2/3)·log₂(2/3) − (1/3)·log₂(1/3)
          = (2/3)·(1.6 − 1) + (1/3)·1.6 = 0.4 + 0.533 = 0.933      (aniq qiymat 0.918)
```
age:
```
youth : 3 ta (yes 0, no 3) → Info = 0
middle: 2 ta (yes 2, no 0) → Info = 0
senior: 3 ta (yes 2, no 1) → Info = 0.933
Info_age(D) = (3/8)·0 + (2/8)·0 + (3/8)·0.933 = 0.35         (aniq: 0.344)
```
income:
```
high  : 3 ta (yes 1, no 2) → Info = 0.933
medium: 2 ta (yes 1, no 1) → Info = 1
low   : 3 ta (yes 2, no 1) → Info = 0.933
Info_income(D) = (3/8)·0.933 + (2/8)·1 + (3/8)·0.933
               = 0.35 + 0.25 + 0.35 = 0.95             (aniq: 0.939)
```
**(c)**
```
Gain(age)    = 1 − 0.35 = 0.65     (aniq: 0.656)
Gain(income) = 1 − 0.95 = 0.05     (aniq: 0.061)
```
**(d)** Gain(age) > Gain(income), shuning uchun bo'linish mezoni **age**.

### HW1-5. Confusion Matrix [16 ball] (10-bo'lim)
**(a) M1 — firibgarlikni aniqlash.** Jami 1000, haqiqiy firibgarlik 5. Model 10 tasini "firibgarlik" dedi, ulardan 3 tasi to'g'ri.
```
                  Bashorat: Yes   Bashorat: No   Total
Haqiqiy Yes       TP = 3          FN = 2         5
Haqiqiy No        FP = 7          TN = 988       995
Total             10              990            1000

Accuracy  = (3 + 988)/1000 = 99.1%
Precision = 3/10           = 30%
Recall    = 3/5            = 60%
```
**(b) M2 — kredit tasdiqlash.** Jami 1000, haqiqiy tasdiqlash 502. Model 500 tasini "tasdiqlash" dedi, ulardan 499 tasi to'g'ri.
```
                  Bashorat: Yes   Bashorat: No   Total
Haqiqiy Yes       TP = 499        FN = 3         502
Haqiqiy No        FP = 1          TN = 497       498
Total             500             500            1000

Accuracy  = (499 + 497)/1000 = 99.6%
Precision = 499/500          = 99.8%
Recall    = 499/502          = 99.4%
```
**Xulosa:** ikkala modelning accuracy'si ~99%, lekin M1 aslida yomon: u firibgarliklarning faqat 60% ini topadi va "firibgarlik" degan har 10 ta signalning 7 tasi yolg'on. Sababi ma'lumot juda nomutanosib (firibgarlik 0.5%). M2 da sinflar teng, shuning uchun accuracy ishonchli.

### HW2

### HW2-1. True/False [10 ball]

| | Javob | Izoh |
|---|---|---|
| a | **F** | Firibgarlikda eng muhimi **recall** (sensitivity): firibgarlikni o'tkazib yuborish (FN) eng qimmat xato. HW1-5(a) dagi model ham shuni ko'rsatadi. |
| b | **T** | Dropout'da har bir mini-batch oldidan yashirin neyronlarning yarmi tasodifiy va vaqtincha o'chiriladi, keyingi mini-batch uchun boshqa yarmi tanlanadi. |
| c | **T** | δ = ∂C/∂z: z ni ozgina o'zgartirsak, cost qanchalik o'zgarishini bildiradi (13-bo'lim). |
| d | **T** | Hadoop'da ma'lumotni tugunlar orasida ko'chirishni dasturchi yozmaydi, buni HDFS o'zi bajaradi (3-bo'lim). |
| e | **T** | Kichikroq tarmoqning parametrlari kam, u ma'lumotni "yodlab olishi" qiyinroq. Bu overfitting'ni kamaytirish usullaridan biri (ko'proq ma'lumot yig'ish va regularization bilan birga). |
| f | **T** | k-fold cross-validation'da ma'lumot tasodifiy ravishda k ta o'zaro kesishmaydigan, taxminan teng qismga bo'linadi (10-bo'lim). |
| g | **T** | Frequent pattern'lar klassifikatsiya va klaster tahlilida ham ishlatiladi (masalan, ko'p umumiy frequent pattern'ga ega obyektlarni bir klasterga yig'ish). |
| h | **F** | Aksincha: confidence = count(X∪Y)/count(X), support = count(X∪Y)/N. count(X) ≤ N bo'lgani uchun **confidence ≥ support** har doim. |
| i | **F** | L2 og'irlikni w ga **proporsional** kamaytiradi (w kichik bo'lsa, kamayish ham kichik). L1 esa har doim **o'zgarmas** miqdorga kamaytiradi. Shuning uchun w kichik bo'lganda L1 ko'proq kamaytiradi. |
| j | **F** | Bagging **qaytarish bilan** tanlaydi (bitta yozuv bir necha marta tushishi mumkin). Mini-batch'da esa ma'lumot aralashtiriladi va qaytarishsiz bo'linadi: bitta epoxada har bir misol bir marta ishlatiladi. |

Eslatma: b, e va i bandlaridagi dropout, overfitting va L1/L2 regularization mavzulari papkadagi ma'ruza fayllarida yo'q (keyingi haftalar). Javoblar shu mavzular bo'yicha kursda ishlatiladigan standart manbaga (Nielsen, *Neural Networks and Deep Learning*, 3-bob) asoslangan.

### HW2-2. Least Squares [14 ball] (12-bo'lim)
Ma'lumot: (1,3), (3,5), (4,6), (5,8), (7,10). C = Σ(yᵢ − (axᵢ + b))².

**(a)** ∂C/∂a = 0 va ∂C/∂b = 0 dan:
```
∂C/∂a = Σ −2xᵢ(yᵢ − axᵢ − b) = 0   →  a·Σx² + b·Σx = Σxy
∂C/∂b = Σ −2(yᵢ − axᵢ − b)   = 0   →  a·Σx  + b·n  = Σy

Σx  = 1+3+4+5+7       = 20        Σx² = 1+9+16+25+49    = 100
Σy  = 3+5+6+8+10      = 32        Σxy = 3+15+24+40+70   = 152
n   = 5

100a + 20b = 152     ... (1)
 20a +  5b =  32     ... (2)
```
**(b)** (2) ni 4 ga ko'paytiramiz: 80a + 20b = 128. (1) dan ayiramiz: 20a = 24 → **a = 1.2**. (2) ga qo'yamiz: 24 + 5b = 32 → **b = 1.6**.

**(c)** y(10) = 1.2·10 + 1.6 = **13.6**

### HW2-3. BP3 isboti [8 ball] (14.4-bo'lim)
```
∂C/∂bˡⱼ = Σₖ (∂C/∂zˡₖ)·(∂zˡₖ/∂bˡⱼ)               (chain rule)
zˡₖ = Σₕ wˡₖₕ·aˡ⁻¹ₕ + bˡₖ
∂zˡₖ/∂bˡⱼ = 1  (k = j bo'lsa),   0  (k ≠ j bo'lsa)
∂C/∂bˡⱼ = (∂C/∂zˡⱼ)·1 = δˡⱼ                        ■
```
Har bir qadamni so'z bilan ham izohlang: "bˡⱼ faqat zˡⱼ ichida qatnashadi va koeffitsienti 1, shuning uchun yig'indidan faqat k = j hadi qoladi".

### HW2-4. AdaBoost [18 ball] (11-bo'lim)
d = 4, boshlang'ich og'irliklar 1/4 = 0.25.

**1-raund:** D1 = (X1, X2, X3, X3). M1 X2 va X3 ni to'g'ri, X1 ni noto'g'ri klassifikatsiya qildi.

**(a)** D1 da faqat X1 xato va u bir marta uchraydi:
```
error(M1) = w(X1)·1 = 0.25
```
**(b)** error/(1 − error) = 0.25/0.75 = 1/3. Faqat to'g'ri klassifikatsiya qilinganlar ko'paytiriladi:
```
X1: xato         → 0.25
X2: to'g'ri      → 0.25 × 1/3 = 0.083
X3: to'g'ri      → 0.25 × 1/3 = 0.083     (D1 da 2 marta, lekin 1 marta ko'paytiriladi)
X4: D1 da yo'q   → 0.25
```
**(c)**
```
Eski og'irliklar yig'indisi = 0.25 × 4 = 1
Yangi og'irliklar yig'indisi = 0.25 + 0.083 + 0.083 + 0.25 = 0.667
Normallashtirish (0.667 ga bo'lish):
X1 = 0.375   X2 = 0.125   X3 = 0.125   X4 = 0.375
```
**2-raund:** D2 = (X1, X1, X2, X4). M2 X1 va X2 ni to'g'ri, X4 ni noto'g'ri klassifikatsiya qildi.
```
error(M2) = w(X4) = 0.375      (0.5 dan kichik, model qabul qilinadi)
error/(1 − error) = 0.375/0.625 = 0.6
```
**(d)**
```
X1: to'g'ri      → 0.375 × 0.6 = 0.225
X2: to'g'ri      → 0.125 × 0.6 = 0.075
X3: D2 da yo'q   → 0.125
X4: xato         → 0.375
```
**(e)**
```
Eski og'irliklar yig'indisi  = 0.375 + 0.125 + 0.125 + 0.375 = 1
Yangi og'irliklar yig'indisi = 0.225 + 0.075 + 0.125 + 0.375 = 0.8
Normallashtirish (0.8 ga bo'lish):
X1 = 0.281   X2 = 0.094   X3 = 0.156   X4 = 0.469
Tekshirish: 0.281 + 0.094 + 0.156 + 0.469 = 1 ✓
```

### HW2-5. Feedforward va Back Propagation [50 ball] (13, 14-bo'limlar)
```
w² = [ −1  0 ]    b² = [ −1 ]    w³ = [ −1  1  −1 ]    b³ = [ 1 ]
     [ −1  1 ]         [  1 ]
     [ −1  1 ]         [ −1 ]
X = [ 0  0  1  1 ]     Y = [ 1  1  1  1 ]     η = 0.4
    [ 0  1  0  1 ]
```
**(a) Z² = w²·X + b²**
```
w²·X = [ 0   0  −1  −1 ]  + b²  →   Z² = [ −1  −1  −2  −2 ]
       [ 0   1  −1   0 ]                 [  1   2   0   1 ]
       [ 0   1  −1   0 ]                 [ −1   0  −2  −1 ]
```
**(b) A² = σ(Z²)**
```
A² = [ 0.269  0.269  0.119  0.119 ]
     [ 0.731  0.881  0.5    0.731 ]
     [ 0.269  0.5    0.119  0.269 ]
```
**(c) Z³ = w³·A² + b³ = −(1-qator) + (2-qator) − (3-qator) + 1**
```
1-ustun: −0.269 + 0.731 − 0.269 + 1 = 1.193
2-ustun: −0.269 + 0.881 − 0.5   + 1 = 1.112
3-ustun: −0.119 + 0.5   − 0.119 + 1 = 1.262
4-ustun: −0.119 + 0.731 − 0.269 + 1 = 1.343
Z³ = [1.193, 1.112, 1.262, 1.343]
```
**(d) A³ = σ(Z³)** (jadvaldan): **[0.767, 0.753, 0.779, 0.793]**

**(e–h) δ³ = (a − y)·a·(1 − a)**, hamma y = 1:
```
¹δ³ = (0.767 − 1)·0.767·0.233 = −0.233·0.767·0.233 = −0.042
²δ³ = (0.753 − 1)·0.753·0.247 = −0.247·0.753·0.247 = −0.046
³δ³ = (0.779 − 1)·0.779·0.221 = −0.221·0.779·0.221 = −0.038
⁴δ³ = (0.793 − 1)·0.793·0.207 = −0.207·0.793·0.207 = −0.034
```
**(i) O'rtacha ∂C/∂b³** = (−0.042 − 0.046 − 0.038 − 0.034)/4 = −0.160/4 = **−0.040**

**(j) O'rtacha ∂C/∂w³**
```
∂C/∂w³₁₁ = (0.269·(−0.042) + 0.269·(−0.046) + 0.119·(−0.038) + 0.119·(−0.034))/4
         = (−0.0113 − 0.0124 − 0.0045 − 0.0040)/4 = −0.0322/4 = −0.008
∂C/∂w³₁₂ = (0.731·(−0.042) + 0.881·(−0.046) + 0.5·(−0.038) + 0.731·(−0.034))/4
         = (−0.0307 − 0.0405 − 0.0190 − 0.0249)/4 = −0.1151/4 = −0.029
∂C/∂w³₁₃ = (0.269·(−0.042) + 0.5·(−0.046) + 0.119·(−0.038) + 0.269·(−0.034))/4
         = (−0.0113 − 0.0230 − 0.0045 − 0.0091)/4 = −0.0479/4 = −0.012
∂C/∂w³ = [−0.008, −0.029, −0.012]
```
**(k) Yangi b³** = 1 − 0.4·(−0.040) = **1.016**

**(l) Yangi w³** = [−1, 1, −1] − 0.4·[−0.008, −0.029, −0.012] = **[−0.997, 1.012, −0.995]**

**Talqin:** hamma labellar 1, tarmoq esa ~0.77 deydi. Shuning uchun hamma δ³ manfiy, b³ oshadi va barcha w³ og'irliklari oshadi (2-og'irlik eng ko'p, chunki 2-yashirin neyron eng faol: a² ≈ 0.5–0.88). Keyingi qadamda chiqish 1 ga yaqinlashadi.

<div style="page-break-before: always"></div>

## 18. Uy vazifasi uslubidagi mashq masalalar

Bu masalalar HW1 va HW2 bilan bir xil formatda tuzilgan: savollar ketma-ketligi, ball taqsimoti va yaxlitlash qoidalari ham o'sha. Raqamlar boshqa. Har bir variantni 90 daqiqada, kalkulyator bilan yechib ko'ring. A va B variantlarining javoblari H9 dan keyin, backprop'ga bag'ishlangan C, Apriori/decision tree'ga bag'ishlangan D, MapReduce/AdaBoost'ga bag'ishlangan E, neyron tarmoq/least squares'ga bag'ishlangan F, K-means/Jaccard'ga bag'ishlangan G, data mining/klassifikatsiyaga bag'ishlangan H, Hadoop/Cloud'ga bag'ishlangan I cross-entropy/deep learning'ga bag'ishlangan J va RNN/NLP'ga bag'ishlangan K variantlarining javoblari esa har birining o'zidan keyin berilgan. Barcha javoblar kompyuterda tekshirilgan. Javoblardan keyin har bir variant uchun **vizual sharh** bor: mavzuning grafiklari va ularni qanday o'qish, qanday shakl qanday natijani bildirishi haqida izohlar.

### Variant A (HW1 uslubida)

### H1. Frequent Pattern Mining [37 ball]
```
T0 = {B, C, E}          T3 = {B, C, E, F}
T1 = {A, B, C, E}       T4 = {A, B, C, E}
T2 = {A, B, E}
min_sup = 60%, min_conf = 80%
```
- (a) Frequent 1-itemsets ni yozing.
- (b) 2-itemsets: self-join natijasi va nomzodlar (candidate).
- (c) Frequent 2-itemsets.
- (d) 3-itemsets: self-join natijasi, nomzodlar va frequent 3-itemsets. 4-itemset nomzodi bormi?
- (e) Barcha kuchli qoidalarni support va confidence bilan yozing: `{X} → {Y}, xx%, yy%`.

### H2. Inverted Index va PageRank [25 ball]
```
D0: DATA CLOUD SPARK           D0 → D1, D2
D1: SPARK HADOOP DATA          D1 → D3
D2: CLOUD AI                   D2 → D0, D1, D3
D3: AI DATA HADOOP             D3 → D0
```
- (a) M0–M3 Mapper'lar D0–D3 ni oladi. Inverted index uchun har bir Mapper chiqishini yozing.
- (b) R0 birinchi harfi 'A'–'J' bo'lgan kalitlarni, R1 qolganlarini oladi. Reducer chiqishlarini yozing.
- (c) PR(A) = d·Σ PR(Tᵢ)/C(Tᵢ) + (1 − d)/N, d = 0.8, d faqat Reducer'da ko'paytiriladi. Boshlang'ich PageRank 12. Ikkinchi qismni hisobga olmang. Mapper chiqishlarini yozing (0.1 gacha yaxlitlang).
- (d) R0–R3 Reducer chiqishlarini yozing.
- (e) Yana bitta MapReduce sikli: Mapper va Reducer chiqishlari.
- (f) Foydalanuvchi **DATA HADOOP** deb qidirsa, hujjatlar qaysi tartibda chiqadi?

### H3. Tavsiya tizimi [7 ball]
"Big Stream" kompaniyasida 6 ta mijoz bor. C1: M1, M2, M5. C2: M2, M3, M4, M6. C3: M1, M3, M4. C4: M1, M2, M4. C5: M2, M4, M5, M6. C6: M1, M2, M3, M4. C4 uchun eng o'xshash 3 ta mijoz Jaccard koeffitsienti bilan topiladi. Ular ko'rgan, lekin C4 ko'rmagan filmlar tavsiya qilinadi.

- (a) Jaccard(C4, C1), (C4, C2), (C4, C3), (C4, C5), (C4, C6) ni hisoblang.
- (b) C4 ga tavsiya ro'yxatini yozing.

### H4. Decision Tree [15 ball]
Sinf belgisi: play (yes/no).
```
RID  outlook    temp   play
1    sunny      hot    no
2    sunny      hot    no
3    overcast   hot    yes
4    rain       mild   yes
5    rain       cool   yes
6    rain       cool   no
7    overcast   cool   yes
8    sunny      mild   no
9    sunny      cool   yes
10   rain       mild   yes
```
log₂ jadvali: log₂1 = 0, log₂2 = 1, log₂3 = 1.6, log₂4 = 2, log₂6 = 2.6, log₂10 = 3.3.

- (a) Info(D) ni toping.
- (b) Info_outlook(D) va Info_temp(D) ni toping.
- (c) Gain(outlook) va Gain(temp) ni toping.
- (d) Qaysi atribut bo'linish mezoni bo'ladi?

### H5. Confusion Matrix [16 ball]
- (a) M1 modeli kasallikni aniqlaydi. 2000 ta test, ulardan 40 tasi haqiqatan kasal. M1 50 kishini "kasal" dedi, ulardan 30 tasi haqiqatan kasal. Confusion matrix'ni to'ldiring va accuracy, precision, recall'ni toping.
- (b) M2 modeli spam'ni aniqlaydi. 1000 ta xat, ulardan 400 tasi spam. M2 380 ta xatni "spam" dedi, ulardan 360 tasi haqiqatan spam. Xuddi shuni bajaring.
- (c) M1 uchun qaysi metrika eng muhim? Nima uchun?

### Variant B (HW2 uslubida)

### H6. True/False [10 ball]
- a. Apriori'da biror itemset frequent bo'lmasa, uning hech bir superset'i frequent bo'lmaydi.
- b. MapReduce'da Reducer'lar Mapper'lar ishini boshlashidan oldin ishga tushadi.
- c. Jaccard koeffitsienti har doim 0 va 1 orasida bo'ladi.
- d. Decision tree'da information gain eng kichik bo'lgan atribut tanlanadi.
- e. Sinflar nomutanosib bo'lsa, accuracy ishonchli metrika emas.
- f. AdaBoost'da to'g'ri klassifikatsiya qilingan tuple'larning og'irligi oshadi.
- g. AdaBoost'da error(Mᵢ) > 0.5 bo'lsa, model tashlanadi va qaytadan quriladi.
- h. Bagging'da har bir model aynan bir xil training set bilan o'qitiladi.
- i. Sigmoid hosilasi σ'(z) ning eng katta qiymati 0.25.
- j. Cross-entropy cost'da chiqish qatlami gradientida σ'(z) ko'paytuvchisi qoladi.

### H7. Least Squares [14 ball]
Ma'lumot: (1, 2), (2, 4), (3, 5), (4, 7), (5, 7). Model y = ax + b, C = Σ(yᵢ − (axᵢ + b))².

- (a) Cost'ni minimallashtiradigan 2 ta chiziqli tenglamani yozing.
- (b) a va b ni toping.
- (c) x = 8 bo'lganda y qancha?

### H8. AdaBoost [18 ball]
d = 5, boshlang'ich og'irliklar 1/5. 3 xonagacha yaxlitlang.

1-raund: D1 = (X1, X2, X2, X4, X5). M1 X1, X2, X5 ni to'g'ri, X4 ni noto'g'ri klassifikatsiya qildi.
- (a) error(M1) ni toping.
- (b) Normallashtirishdan oldingi og'irliklar.
- (c) Eski va yangi og'irliklar yig'indisi, normallashtirilgan og'irliklar.

2-raund: D2 = (X1, X3, X4, X4, X5). M2 X3, X4, X5 ni to'g'ri, X1 ni noto'g'ri klassifikatsiya qildi.
- (d) error(M2) va normallashtirishdan oldingi og'irliklar.
- (e) Eski va yangi yig'indi, normallashtirilgan og'irliklar.

### H9. Feedforward va Back Propagation [50 ball]
2-2-1 tarmoq, sigmoid, quadratic cost, mini-batch o'lchami 3. Barcha sonlarni 0.001 gacha yaxlitlang.
```
w² = [ 1  −1 ]    b² = [  0 ]    w³ = [ 1  −1 ]    b³ = [ 0 ]
     [ 0   1 ]         [ −1 ]
X = [ 0  1  1 ]    Y = [ 0  1  1 ]    η = 0.4
    [ 1  0  1 ]

z :  −1     0     1      −0.231  0.462
σ :  0.269  0.5   0.731  0.443   0.613
```
- (a) Z² = w²·X + b² (matritsa ko'rinishida).
- (b) A² = σ(Z²).
- (c) Z³ = w³·A² + b³.
- (d) A³ = σ(Z³).
- (e–g) ¹δ³, ²δ³, ³δ³ (BP1: δ³ = (a³ − y)·σ'(z³)).
- (h) O'rtacha ∂C/∂b³.
- (i) O'rtacha ∂C/∂w³.
- (j) Yangi b³ va w³.
- (k) 1-kirish uchun ¹δ² ni BP2 bo'yicha toping.

<div style="page-break-before: always"></div>

### 18-bo'lim javoblari

### H1 javobi
Bu safar 5 ta tranzaksiya (HW1 da 4 ta edi): support count ≥ 5 × 0.6 = **3**.
```
(a) A:3 ✓  B:5 ✓  C:4 ✓  E:5 ✓  F:1 ✗        L1 = {A}, {B}, {C}, {E}

(b) Self-join = Nomzodlar = {A,B}, {A,C}, {A,E}, {B,C}, {B,E}, {C,E}

(c) AB:3 ✓  AC:2 ✗  AE:3 ✓  BC:4 ✓  BE:5 ✓  CE:4 ✓
    L2 = {A,B}, {A,E}, {B,C}, {B,E}, {C,E}

(d) Self-join (birinchi elementi bir xil):
    A: {A,B}+{A,E} → {A,B,E}
    B: {B,C}+{B,E} → {B,C,E}
    C: faqat {C,E}
    Pruning: {A,B,E}: AB ✓ AE ✓ BE ✓     {B,C,E}: BC ✓ BE ✓ CE ✓
    Nomzodlar = {A,B,E}, {B,C,E}
    Sanash: {A,B,E}: 3 ✓   {B,C,E}: 4 ✓
    L3 = {A,B,E}, {B,C,E}
    4-itemset: {A,B,E} va {B,C,E} ning birinchi 2 elementi har xil → nomzod yo'q.
```
**(e)** Kuchli qoidalar (16 ta):
```
{A} → {B},     60%, 3/3 = 100%       {A} → {B,E},   60%, 3/3 = 100%
{A} → {E},     60%, 3/3 = 100%       {A,B} → {E},   60%, 3/3 = 100%
{B} → {C},     80%, 4/5 =  80%       {A,E} → {B},   60%, 3/3 = 100%
{C} → {B},     80%, 4/4 = 100%       {B} → {C,E},   80%, 4/5 =  80%
{B} → {E},    100%, 5/5 = 100%       {C} → {B,E},   80%, 4/4 = 100%
{E} → {B},    100%, 5/5 = 100%       {E} → {B,C},   80%, 4/5 =  80%
{C} → {E},     80%, 4/4 = 100%       {B,C} → {E},   80%, 4/4 = 100%
{E} → {C},     80%, 4/5 =  80%       {B,E} → {C},   80%, 4/5 =  80%
                                     {C,E} → {B},   80%, 4/4 = 100%
```
O'tmaganlar (confidence 3/5 = 60%): B → A, E → A, B → AE, E → AB, BE → A.

**Tuzoq:** 80% chegarada qoidalar "≥" bilan o'tadi. B → C (4/5 = 80%) kuchli qoida.

### H2 javobi
```
(a) M0 = <DATA, D0>, <CLOUD, D0>, <SPARK, D0>
    M1 = <SPARK, D1>, <HADOOP, D1>, <DATA, D1>
    M2 = <CLOUD, D2>, <AI, D2>
    M3 = <AI, D3>, <DATA, D3>, <HADOOP, D3>

(b) R0 = <AI, (D2, D3)>, <CLOUD, (D0, D2)>, <DATA, (D0, D1, D3)>, <HADOOP, (D1, D3)>
    R1 = <SPARK, (D0, D1)>
```
**(c, d) 1-sikl**
```
M0 = <D1, 12/2 = 6.0>, <D2, 6.0>
M1 = <D3, 12/1 = 12.0>
M2 = <D0, 12/3 = 4.0>, <D1, 4.0>, <D3, 4.0>
M3 = <D0, 12.0>

R0 = <D0, 0.8 × (4.0 + 12.0) = 12.8>
R1 = <D1, 0.8 × (6.0 + 4.0)  = 8.0>
R2 = <D2, 0.8 × 6.0          = 4.8>
R3 = <D3, 0.8 × (12.0 + 4.0) = 12.8>
```
**(e) 2-sikl**
```
M0 = <D1, 12.8/2 = 6.4>, <D2, 6.4>
M1 = <D3, 8.0>
M2 = <D0, 4.8/3 = 1.6>, <D1, 1.6>, <D3, 1.6>
M3 = <D0, 12.8>

R0 = <D0, 0.8 × (1.6 + 12.8) = 0.8 × 14.4 = 11.52 ≈ 11.5>
R1 = <D1, 0.8 × (6.4 + 1.6)  = 6.4>
R2 = <D2, 0.8 × 6.4          = 5.12  ≈ 5.1>
R3 = <D3, 0.8 × (8.0 + 1.6)  = 7.68  ≈ 7.7>
```
**(f)** DATA → (D0, D1, D3), HADOOP → (D1, D3). Kesishma: D1, D3. Tartib: **D3 (7.7) → D1 (6.4)**. D0 ning PageRank'i eng katta, lekin unda HADOOP yo'q, shuning uchun u chiqmaydi.

### H3 javobi
C4 = {M1, M2, M4}
```
Jaccard(C4, C1) = |{M1,M2}|    / |{M1,M2,M4,M5}|       = 2/4 = 0.50
Jaccard(C4, C2) = |{M2,M4}|    / |{M1,M2,M3,M4,M6}|    = 2/5 = 0.40
Jaccard(C4, C3) = |{M1,M4}|    / |{M1,M2,M3,M4}|       = 2/4 = 0.50
Jaccard(C4, C5) = |{M2,M4}|    / |{M1,M2,M4,M5,M6}|    = 2/5 = 0.40
Jaccard(C4, C6) = |{M1,M2,M4}| / |{M1,M2,M3,M4}|       = 3/4 = 0.75
```
Eng o'xshash 3 kishi: C6 (0.75), C1 (0.5), C3 (0.5). Ularning C4 ko'rmagan filmlari: C6 → M3, C1 → M5, C3 → M3.
Tavsiya ro'yxati: **{M3, M5}** (M3 ikki marta chiqsa ham, ro'yxatda bir marta yoziladi).

### H4 javobi
Kasrlarning log₂ qiymati: log₂(a/b) = log₂a − log₂b.

**(a)** yes = 6, no = 4:
```
Info(D) = −0.6·(log₂6 − log₂10) − 0.4·(log₂4 − log₂10)
        = 0.6·(3.3 − 2.6) + 0.4·(3.3 − 2) = 0.42 + 0.52 = 0.94      (aniq: 0.971)
```
**(b)** 4 ta yozuvli guruh (3:1) va 3 ta yozuvli guruh (2:1) entropiyasi:
```
Info(3,1) = 0.75·(2 − 1.6) + 0.25·(2 − 0) = 0.3 + 0.5 = 0.8          (aniq: 0.811)
Info(2,1) = (2/3)·(1.6 − 1) + (1/3)·1.6  = 0.4 + 0.533 = 0.933       (aniq: 0.918)

outlook:  sunny 4 ta (1 yes, 3 no) → 0.8
          overcast 2 ta (2 yes, 0 no) → 0
          rain 4 ta (3 yes, 1 no) → 0.8
Info_outlook(D) = 0.4·0.8 + 0.2·0 + 0.4·0.8 = 0.64                    (aniq: 0.649)

temp:     hot 3 ta (1 yes, 2 no) → 0.933
          mild 3 ta (2 yes, 1 no) → 0.933
          cool 4 ta (3 yes, 1 no) → 0.8
Info_temp(D) = 0.3·0.933 + 0.3·0.933 + 0.4·0.8
             = 0.28 + 0.28 + 0.32 = 0.88                (aniq: 0.875)
```
**(c)**
```
Gain(outlook) = 0.94 − 0.64 = 0.30     (aniq: 0.322)
Gain(temp)    = 0.94 − 0.88 = 0.06     (aniq: 0.095)
```
**(d)** **outlook**. Uning "overcast" qiymati sof guruh beradi (hammasi yes), shuning uchun gain katta.

### H5 javobi
```
(a) M1         Bashorat: Yes   Bashorat: No   Total
    Haqiqiy Yes  TP = 30         FN = 10        40
    Haqiqiy No   FP = 20         TN = 1940      1960
    Total        50              1950           2000

    Accuracy  = (30 + 1940)/2000 = 98.5%
    Precision = 30/50            = 60%
    Recall    = 30/40            = 75%

(b) M2         Bashorat: Yes   Bashorat: No   Total
    Haqiqiy Yes  TP = 360        FN = 40        400
    Haqiqiy No   FP = 20         TN = 580       600
    Total        380             620            1000

    Accuracy  = (360 + 580)/1000 = 94%
    Precision = 360/380          = 94.7%
    Recall    = 360/400          = 90%
```
**(c)** M1 uchun **recall** muhim: kasal odamni "sog'" deb qo'yib yuborish (FN) eng xavfli xato. Accuracy 98.5% bo'lsa ham, 40 ta kasaldan 10 tasi topilmadi. Spam'da esa precision muhimroq: muhim xatni spam'ga tashlab yuborish (FP) qimmatroq.

### H6 javobi
| | Javob | Izoh |
|---|---|---|
| a | **T** | Apriori xossasi: frequent itemset'ning barcha qism-to'plamlari ham frequent. Teskarisi: infrequent itemset'ning superset'i infrequent. |
| b | **F** | Reducer Mapper chiqishlari (shuffle va sort) tayyor bo'lgandan keyin ishlaydi. |
| c | **T** | Kesishma birlashmadan katta bo'lolmaydi: 0 ≤ \|A∩B\|/\|A∪B\| ≤ 1. |
| d | **F** | Gain **eng katta** atribut tanlanadi (Info_A(D) eng kichigi). |
| e | **T** | HW1-5(a) va H5(a) dagi kabi: hammasini "no" desa ham accuracy yuqori chiqadi. |
| f | **F** | To'g'rilarning og'irligi error/(1 − error) ga ko'paytirilib **kamayadi**. Normallashtirishdan keyin xatolarning og'irligi nisbatan oshadi. |
| g | **T** | error > 0.5 bo'lsa model tasodifiy taxmindan yomon, u tashlanadi va yangi D tanlanadi. |
| h | **F** | Har bir model qaytarish bilan tanlangan **o'z** bootstrap namunasida o'qitiladi. |
| i | **T** | σ'(z) = σ(1 − σ), maksimumi z = 0 da: 0.5·0.5 = 0.25. |
| j | **F** | Cross-entropy'da σ'(z) qisqarib ketadi: ∂C/∂b = a − y. Shuning uchun sekin o'rganish muammosi yo'qoladi. |

### H7 javobi
```
Σx = 15    Σy = 25    Σx² = 1+4+9+16+25 = 55    Σxy = 2+8+15+28+35 = 88    n = 5

(a) a·Σx² + b·Σx = Σxy   →   55a + 15b = 88     ... (1)
    a·Σx  + b·n  = Σy    →   15a +  5b = 25     ... (2)

(b) (2) × 3:  45a + 15b = 75.   (1) − shu:  10a = 13  →  a = 1.3
    (2) ga:   19.5 + 5b = 25  →  b = 1.1

(c) y(8) = 1.3·8 + 1.1 = 11.5
```

### H8 javobi
**1-raund**
```
(a) D1 da xato faqat X4:  error(M1) = 0.2
    error/(1 − error) = 0.2/0.8 = 0.25

(b) X1: to'g'ri     → 0.2 × 0.25 = 0.05
    X2: to'g'ri     → 0.2 × 0.25 = 0.05      (2 marta tushgan, 1 marta ko'paytiriladi)
    X3: D1 da yo'q  → 0.2
    X4: xato        → 0.2
    X5: to'g'ri     → 0.2 × 0.25 = 0.05

(c) Eski yig'indi = 1,  yangi yig'indi = 0.05 + 0.05 + 0.2 + 0.2 + 0.05 = 0.55
    X1 = 0.05/0.55 = 0.091   X2 = 0.091   X5 = 0.091
    X3 = 0.2/0.55  = 0.364   X4 = 0.364
```
**2-raund**
```
(d) D2 da xato faqat X1:  error(M2) = 0.091
    error/(1 − error) = 0.091/0.909 = 0.1

    X1: xato        → 0.091
    X2: D2 da yo'q  → 0.091
    X3: to'g'ri     → 0.364 × 0.1 = 0.036
    X4: to'g'ri     → 0.364 × 0.1 = 0.036
    X5: to'g'ri     → 0.091 × 0.1 = 0.009

(e) Eski yig'indi = 0.091 + 0.091 + 0.364 + 0.364 + 0.091 = 1.001 ≈ 1
    Yangi yig'indi = 0.091 + 0.091 + 0.036 + 0.036 + 0.009 = 0.263
    X1 = 0.091/0.263 = 0.346   X2 = 0.346   X3 = 0.036/0.263 = 0.137
    X4 = 0.137                 X5 = 0.009/0.263 = 0.034
```
**Kuzatish:** X2 ikkala raundda ham hech qachon xato qilinmagan, lekin uning og'irligi 0.2 dan 0.346 ga oshdi. Sababi: 2-raundda u D2 ga tushmadi, og'irligi o'zgarmadi, boshqalarniki esa kamaydi. Normallashtirish faqat nisbatni saqlaydi.

### H9 javobi
**(a)**
```
w²·X = [ 1·0 − 1·1   1·1 − 1·0   1·1 − 1·1 ]  =  [ −1   1   0 ]
       [ 0·0 + 1·1   0·1 + 1·0   0·1 + 1·1 ]     [  1   0   1 ]

Z² = w²·X + b² = [ −1   1   0 ]
                 [  0  −1   0 ]
```
**(b)**
```
A² = [ 0.269  0.731  0.5 ]
     [ 0.5    0.269  0.5 ]
```
**(c)** Z³ = 1·(1-qator) − 1·(2-qator) + 0:
```
Z³ = [0.269 − 0.5,  0.731 − 0.269,  0.5 − 0.5] = [−0.231, 0.462, 0]
```
**(d)** A³ = [0.443, 0.613, 0.5]

**(e–g)**
```
¹δ³ = (0.443 − 0)·0.443·0.557 =  0.443·0.443·0.557 =  0.109
²δ³ = (0.613 − 1)·0.613·0.387 = −0.387·0.613·0.387 = −0.092
³δ³ = (0.5 − 1)·0.5·0.5       = −0.125
```
**(h)** ∂C/∂b³ = (0.109 − 0.092 − 0.125)/3 = −0.108/3 = **−0.036**

**(i)** ∂C/∂w³ = (1/3)·Σ δ³·(a²)ᵀ:
```
∂C/∂w³₁₁ = (0.269·0.109 + 0.731·(−0.092) + 0.5·(−0.125))/3
         = (0.029 − 0.067 − 0.063)/3 = −0.101/3 = −0.034
∂C/∂w³₁₂ = (0.5·0.109 + 0.269·(−0.092) + 0.5·(−0.125))/3
         = (0.055 − 0.025 − 0.063)/3 = −0.033/3 = −0.011
∂C/∂w³ = [−0.034, −0.011]
```
**(j)**
```
b³ = 0 − 0.4·(−0.036)            = 0.014
w³ = [1, −1] − 0.4·[−0.034, −0.011] = [1.014, −0.996]
```
**(k)** BP2: δ² = ((w³)ᵀ·δ³) ⊙ σ'(z²). 1-kirish: z² = (−1, 0), a² = (0.269, 0.5).
```
(w³)ᵀ·¹δ³ = [1·0.109, −1·0.109]   = [0.109, −0.109]
σ'(z²)    = [0.269·0.731, 0.5·0.5] = [0.197, 0.25]
¹δ²       = [0.109·0.197, −0.109·0.25] = [0.021, −0.027]
```
**Talqin:** 1-kirishda tarmoq 0.443 dedi, kerakli javob esa 0, shuning uchun ¹δ³ musbat. 2- va 3-kirishlarda javob 1 dan kichik, shuning uchun δ³ manfiy. O'rtachada manfiylar ustun, shuning uchun b³ oshdi.

<div style="page-break-before: always"></div>

### Variant A va B: vizual sharh

Bu bo'limda A va B variantlaridagi hisob-kitoblar grafik ko'rinishida berilgan. Har bir grafikdan keyin uch narsa yozilgan: grafik qanday o'qiladi, qanday shakl qanday natijani bildiradi va imtihonda nimaga e'tibor berish kerak. Grafiklarni javoblarni o'qib bo'lgandan keyin ko'ring.

![H1 support'lar](figures/f27_vA_apriori.svg)

**Qanday o'qiladi.** Har bir ustun bitta itemset, balandligi esa uning support count'i. To'q sariq uzuq chiziq min_sup = 3. Ko'k ustunlar chiziqqa yetgan yoki undan oshgan (frequent), kulranglari yetmagan.

**Shakl va natija.**
- Ustun chiziqqa **tegsa** ham frequent hisoblanadi: {A}, {A,B}, {A,E}, {A,B,E} aynan 3 ga teng va o'tadi. Shart "≥" bilan.
- Chapdan o'ngga qarab ustunlar faqat **pasayadi yoki tenglashadi**: {B,E} = 5, {B,C,E} = 4. Bu Apriori xossasining ko'rinishi: itemset kattalashsa, support oshmaydi.
- {F} kulrang bo'lgani uchun F qatnashgan hech bir 2-itemset nomzodlar ro'yxatida yo'q. Kulrang ustun keyingi bosqichdagi butun bir "shoxni" kesib tashlaydi.
- {A,C} = 2 kulrang, shuning uchun A va C ni birga o'z ichiga olgan 3-itemset nomzodlari umuman hosil bo'lmaydi. 3-itemset'lar faqat ikkita qoladi.

**Imtihon uchun.** Avval chegarani hisoblang (5 × 0.6 = 3), keyin har bir sonni chegara bilan solishtiring. Har bir bosqichda frequent bo'lmaganlarni yozib qo'ying: keyingi bosqichdagi pruning shulardan foydalanadi.

![H2 PageRank](figures/f28_vA_pagerank.svg)

**Qanday o'qiladi.** Chapda hujjatlar orasidagi linklar: strelka "kim kimga ovoz beradi"ni ko'rsatadi. Doira qanchalik katta bo'lsa, 2-sikldan keyingi PageRank shunchalik katta. O'ngda har bir hujjatning boshlang'ich (12), 1-sikl va 2-sikl qiymatlari yonma-yon.

**Shakl va natija.**
- D0 ga D2 va D3 dan ovoz keladi, D3 esa unga butun ovozini beradi. Shuning uchun D0 eng yuqorida. Faqat D0 ning "yarim ovozi"ni olgan D2 eng pastda.
- D3 da bitta chiquvchi link bor, shuning uchun u **butun** ovozini D0 ga beradi. D2 esa ovozini uchga bo'lib beradi. Shuning uchun linklar soni emas, ularni bergan sahifaning **chiquvchi linklari soni** ham muhim.
- Legendadagi yig'indilar 48 → 38.4 → 30.7: har siklda 0.8 marta kamayadi. Bu (1 − d)/|D| qismi tashlab yuborilganining belgisi. Tartib (ranking) baribir to'g'ri chiqadi, lekin qiymatlar ehtimollik emas.

**Imtihon uchun.** Har bir Mapper qiymatni r/c ga bo'lib yuboradi, bu yerda c — chiquvchi linklar soni. Natijani tekshirish uchun: yig'indi aynan 0.8 marta kamayishi kerak (40 → 32 → 25.6 kabi). Kamaymasa, bo'lishda xato bor.

![H4 sinf taqsimoti](figures/f29_vA_tree.svg)

**Qanday o'qiladi.** Har bir atribut qiymati uchun ustun: yashil qismi yes yozuvlar, to'q sariq qismi no yozuvlar. Ustun ustida o'sha guruhning entropiyasi (Info).

**Shakl va natija.**
- **Bir rangli** ustun (overcast: faqat yashil) sof guruh: Info = 0. Bunday tarmoq daraxtda darhol barg bo'ladi.
- Ranglari **teng bo'lingan** ustun eng yomon holat: Info = 1. Ustunlar qanchalik bir rangga yaqin bo'lsa, entropiya shunchalik kichik.
- Chap grafikda sof ustun bor, o'ngda hamma ustunlar aralash. Shuning uchun outlook'ning gain'i (0.30) temp'nikidan (0.06) ancha katta.

**Imtihon uchun.** Hisoblamasdan oldin ustunlarni ko'z bilan solishtiring: sof yoki deyarli sof guruhlari ko'p atribut, odatda, eng katta gain'ga ega. Hisob natijasi buni tasdiqlashi kerak.

![H5 confusion matrix](figures/f30_vA_confusion.svg)

**Qanday o'qiladi.** Yashil kataklar to'g'ri javoblar (TP, TN), to'q sariq kataklar xatolar (FN, FP). Yuqori qator haqiqiy kasallar, chap ustun "kasal" degan bashoratlar.

**Shakl va natija.**
- M1 da TN katagi (1940) boshqalardan juda katta, shuning uchun accuracy 98.5% chiqadi. Lekin yuqori qatorga qarang: 40 ta kasaldan 10 tasi FN, ya'ni recall 75%.
- **Diagonal katta, lekin bitta katak juda katta** bo'lsa, accuracy aldaydi. Bunday holda faqat yuqori qatordan (recall) va chap ustundan (precision) hisoblangan metrikalar haqiqiy holatni ko'rsatadi.
- M2 da sinflar muvozanatli (400 va 600), shuning uchun accuracy (94%) boshqa metrikalarga yaqin.

**Imtihon uchun.** Recall = TP/(yuqori qator yig'indisi), precision = TP/(chap ustun yig'indisi). Qator va ustunni adashtirmaslik uchun jadvalga P, N, P', N' yig'indilarini albatta yozing.

![H7 va H8](figures/f31_vB_ls_adaboost.svg)

**Qanday o'qiladi (chap).** Qora nuqtalar ma'lumot, ko'k chiziq least squares chizig'i y = 1.3x + 1.1, to'q sariq vertikal kesmalar qoldiqlar (nuqtadan chiziqqacha). Romb esa x = 8 dagi bashorat.

**Shakl va natija.**
- Least squares to'q sariq kesmalar **kvadratlarining** yig'indisini minimallashtiradi. Nuqtalar chiziqning ikkala tomonida taxminan teng tarqalgan: qoldiqlar yig'indisi 0.
- Nuqtalar chiziqqa yaqin yotsa, model yaxshi. Agar qoldiqlar bir tomonda to'plansa (masalan, o'rtada hammasi chiziqdan yuqorida), bog'liqlik chiziqli emas.
- x = 8 ma'lumot oralig'idan (1–5) tashqarida. Bunday bashorat (ekstrapolyatsiya) xavfliroq, chunki chiziq u yerda tekshirilmagan.

**Qanday o'qiladi (o'ng).** Har bir yozuv uchun uchta ustun: boshlang'ich og'irlik, 1-raunddan va 2-raunddan keyingi og'irlik.

**Shakl va natija.**
- Ustun **ko'tarilsa**, yozuv yo xato klassifikatsiya qilingan (X4 1-raundda, X1 2-raundda), yoki o'sha raundda namunaga tushmagan (X3 1-raundda, X2 2-raundda). Ikkinchi holatda og'irlik o'zgarmaydi, boshqalarniki kamaygani uchun normallashtirishdan keyin nisbatan oshadi.
- Ustun **pasaysa**, yozuv to'g'ri klassifikatsiya qilingan. X5 ikkala raundda to'g'ri, shuning uchun 0.2 → 0.091 → 0.034.
- Har bir raundda ustunlar yig'indisi 1 ga teng bo'lib qoladi.

**Imtihon uchun.** Og'irlik **bir marta** ko'paytiriladi, yozuv namunada necha marta uchrasa ham. Normallashtirishdan keyin yig'indi 1 chiqishini tekshiring.

<div style="page-break-before: always"></div>

### Variant C (Back Propagation chuqurroq)

HW2 da faqat chiqish qatlami (w³, b³) yangilanadi. Imtihonda yashirin qatlam (δ², w², b²) ham so'ralishi mumkin, shuning uchun bu variantda butun backprop zanjiri ishlanadi: BP1 → BP2 → BP3, BP4 → yangilash. Barcha sonlarni 0.001 gacha yaxlitlang. δ ni HW dagi kabi bitta ko'paytma bilan hisoblang: δ = (a − y)·a·(1 − a), oraliq qiymatlarni yaxlitlamang.

### H10. Bitta kirish uchun to'liq backprop [30 ball]
2-2-1 tarmoq, sigmoid, quadratic cost C = ½(a³ − y)².
```
w² = [ 0.5  −0.5 ]    b² = [  0.5 ]    w³ = [ 1  −1 ]    b³ = [ 0 ]
     [ 1     1   ]         [ −2   ]
x = (1, 0),  y = 1,  η = 0.6

z :  −1     1      0.462
σ :  0.269  0.731  0.613
```
- (a) z², a², z³, a³ ni toping.
- (b) δ³ ni toping (BP1).
- (c) δ² ni toping (BP2). Nima uchun δ²₁ va δ²₂ ning ishoralari qarama-qarshi?
- (d) ∂C/∂b³, ∂C/∂w³ (BP3, BP4).
- (e) ∂C/∂b², ∂C/∂w² (BP3, BP4). Nima uchun w² ning 2-ustuni gradienti 0?
- (f) Barcha og'irlik va bias'larni yangilang.
- (g) Yangi parametrlar bilan feedforward natijasi a³ = 0.636. Bu nimani ko'rsatadi?

### H11. Mini-batch, yashirin qatlam bilan [40 ball]
2-2-1 tarmoq, sigmoid, quadratic cost, mini-batch o'lchami 2.
```
w² = [  1  1 ]    b² = [  0 ]    w³ = [ 1  −1 ]    b³ = [ 0 ]
     [ −1  0 ]         [ −1 ]
X = [ 1  1 ]    Y = [ 1  0 ]    η = 0.5
    [ 0  1 ]

z :  −2     1      2      0.612  0.762
σ :  0.119  0.731  0.881  0.648  0.682
```
- (a) Z² = w²·X + b² va A² (matritsa ko'rinishida).
- (b) Z³ va A³.
- (c) ¹δ³ va ²δ³.
- (d) ¹δ² va ²δ² (BP2).
- (e) O'rtacha ∂C/∂b³ va ∂C/∂w³.
- (f) O'rtacha ∂C/∂b² va ∂C/∂w² (2 × 2 matritsa).
- (g) Barcha parametrlarni yangilang.
- (h) Nima uchun gradientlar shunchalik kichik chiqdi?

### H12. Cross-entropy bilan backprop [15 ball]
H10 dagi tarmoq va ma'lumot, lekin cost **cross-entropy**: C = −[y·ln a + (1 − y)·ln(1 − a)].
- (a) δ³ ni toping. Formula nima uchun o'zgardi?
- (b) δ², ∂C/∂w³, ∂C/∂b³, ∂C/∂w², ∂C/∂b² ni toping.
- (c) Parametrlarni yangilang (η = 0.6). Yangi parametrlar bilan a³ = 0.705. H10 natijasi (0.636) bilan solishtiring.

### H13. O'lchamlar (shape) [10 ball]
Tarmoq 3-4-2 (kirish 3, yashirin 4, chiqish 2), mini-batch o'lchami m = 10.
- (a) w², b², w³, b³ ning o'lchamlari? Jami nechta parametr bor?
- (b) X, Z², A², Z³, δ³, δ² ning o'lchamlari?
- (c) ∂C/∂w³ = (1/m)·δ³·(A²)ᵀ ning o'lchami? Nima uchun aynan (A²)ᵀ, A² emas?
- (d) BP2 dagi (w³)ᵀ·δ³ ning o'lchami?

### H14. Isbot va tushuncha [15 ball]
- (a) BP2 ni isbotlang: δˡ = ((wˡ⁺¹)ᵀ·δˡ⁺¹) ⊙ σ'(zˡ).
- (b) BP4 ni isbotlang: ∂C/∂wˡⱼₖ = aˡ⁻¹ₖ·δˡⱼ.
- (c) Neyronning chiqishi 0.99 ga yaqin (to'yingan). Unga kiruvchi og'irliklar nima uchun sekin o'rganadi?
- (d) Kirish aˡ⁻¹ₖ = 0 bo'lsa, wˡⱼₖ og'irlik nima uchun o'zgarmaydi?

<div style="page-break-before: always"></div>

### Variant C javoblari

### H10 javobi
**(a)**
```
z² = w²·x + b² = [0.5·1 − 0.5·0 + 0.5,  1·1 + 1·0 − 2] = [1, −1]
a² = [0.731, 0.269]
z³ = 1·0.731 − 1·0.269 + 0 = 0.462
a³ = 0.613
```
**(b)** δ³ = (0.613 − 1)·0.613·0.387 = −0.387·0.613·0.387 = **−0.092**

**(c)**
```
(w³)ᵀ·δ³ = [1·(−0.092), −1·(−0.092)] = [−0.092, 0.092]
σ'(z²)   = [0.731·0.269, 0.269·0.731] = [0.197, 0.197]
δ²       = [−0.092·0.197, 0.092·0.197] = [−0.018, 0.018]
```
Ishoralar qarama-qarshi, chunki w³₁ = 1, w³₂ = −1. Chiqishni oshirish uchun 1-yashirin neyron faolroq, 2-si esa sustroq bo'lishi kerak.

**(d)**
```
∂C/∂b³ = δ³ = −0.092
∂C/∂w³ = δ³·(a²)ᵀ = [−0.092·0.731, −0.092·0.269] = [−0.067, −0.025]
```
**(e)**
```
∂C/∂b² = δ² = [−0.018, 0.018]
∂C/∂w² = δ²·xᵀ = [ −0.018·1   −0.018·0 ]  =  [ −0.018   0 ]
                 [  0.018·1    0.018·0 ]     [  0.018   0 ]
```
x₂ = 0, shuning uchun 2-kirishdan chiquvchi og'irliklar gradienti 0 (BP4: aˡ⁻¹ₖ = 0).

**(f)** yangi = eski − 0.6·gradient:
```
b³ = 0 − 0.6·(−0.092)                 = 0.055
w³ = [1 + 0.6·0.067, −1 + 0.6·0.025]  = [1.040, −0.985]
b² = [0.5 + 0.6·0.018, −2 − 0.6·0.018] = [0.511, −2.011]
w² = [ 0.5 + 0.011   −0.5 ]  =  [ 0.511  −0.5 ]
     [ 1   − 0.011    1   ]     [ 0.989   1   ]
```
**(g)** a³ 0.613 → 0.636 ga ko'tarildi, ya'ni javob y = 1 ga yaqinlashdi. Bitta qadamda cost ½(0.387)² = 0.075 dan ½(0.364)² = 0.066 ga tushdi.

### H11 javobi
**(a)**
```
w²·X = [ 1·1 + 1·0    1·1 + 1·1 ]  =  [  1   2 ]       Z² = [  1   2 ]
       [ −1·1 + 0     −1·1 + 0  ]     [ −1  −1 ]  + b²       [ −2  −2 ]

A² = [ 0.731  0.881 ]
     [ 0.119  0.119 ]
```
**(b)**
```
Z³ = 1·(1-qator) − 1·(2-qator) + 0 = [0.731 − 0.119, 0.881 − 0.119] = [0.612, 0.762]
A³ = [0.648, 0.682]
```
**(c)**
```
¹δ³ = (0.648 − 1)·0.648·0.352 = −0.352·0.648·0.352 = −0.080
²δ³ = (0.682 − 0)·0.682·0.318 =  0.682·0.682·0.318 =  0.148
```
**(d)** (w³)ᵀ·δ³ = [δ³, −δ³], σ'(z²) = a²(1 − a²):
```
                 1-kirish                    2-kirish
(w³)ᵀ·δ³    [−0.080,  0.080]            [ 0.148, −0.148]
σ'(z²)      [ 0.197,  0.105]            [ 0.105,  0.105]
δ²          [−0.016,  0.008]            [ 0.016, −0.016]

δ² matritsasi (ustunlar = kirishlar):  [ −0.016   0.016 ]
                                       [  0.008  −0.016 ]
```
**(e)**
```
∂C/∂b³   = (−0.080 + 0.148)/2                       = 0.034
∂C/∂w³₁₁ = (0.731·(−0.080) + 0.881·0.148)/2
         = (−0.058 + 0.130)/2 = 0.072/2              = 0.036
∂C/∂w³₁₂ = (0.119·(−0.080) + 0.119·0.148)/2
         = (−0.010 + 0.018)/2 = 0.008/2              = 0.004
```
**(f)** ∂C/∂w²ⱼₖ = (1/2)·Σ δ²ⱼ·xₖ. 1-kirish x = (1, 0), 2-kirish x = (1, 1):
```
∂C/∂w²₁₁ = (−0.016·1 + 0.016·1)/2 =  0
∂C/∂w²₁₂ = (−0.016·0 + 0.016·1)/2 =  0.008
∂C/∂w²₂₁ = ( 0.008·1 − 0.016·1)/2 = −0.004
∂C/∂w²₂₂ = ( 0.008·0 − 0.016·1)/2 = −0.008
∂C/∂b²   = [(−0.016 + 0.016)/2, (0.008 − 0.016)/2] = [0, −0.004]
```
Matritsa ko'rinishida: ∂C/∂w² = (1/2)·δ²·Xᵀ = (1/2)·[−0.016 0.016; 0.008 −0.016]·[1 0; 1 1].

**(g)**
```
b³ = 0 − 0.5·0.034                    = −0.017
w³ = [1 − 0.5·0.036, −1 − 0.5·0.004]  = [0.982, −1.002]
b² = [0 − 0, −1 + 0.5·0.004]          = [0, −0.998]
w² = [  1 − 0       1 − 0.004 ]  =  [  1       0.996 ]
     [ −1 + 0.002   0 + 0.004 ]     [ −0.998   0.004 ]
```
**(h)** Ikki kirish bir-biriga qarama-qarshi "talab" qiladi: 1-kirish chiqishni oshirishni (y = 1), 2-kirish kamaytirishni (y = 0) xohlaydi. δ³ larning ishoralari har xil, o'rtachada ular bir-birini qisman yo'qotadi. Masalan, ∂C/∂w²₁₁ = 0. Bundan tashqari 2-yashirin neyron to'yingan (a = 0.119, σ' = 0.105), shuning uchun uning δ si kichik.

### H12 javobi
**(a)** Cross-entropy'da ∂C/∂a = (a − y)/(a(1 − a)). Uni σ'(z) = a(1 − a) ga ko'paytirsak, maxraj qisqaradi (14.5-bo'lim):
```
δ³ = a³ − y = 0.613 − 1 = −0.387
```
Bu quadratic'dagi −0.092 dan 4.2 marta katta.

**(b)**
```
δ²     = [−0.387·0.197, 0.387·0.197]   = [−0.076, 0.076]
∂C/∂b³ = −0.387
∂C/∂w³ = [−0.387·0.731, −0.387·0.269] = [−0.283, −0.104]
∂C/∂b² = [−0.076, 0.076]
∂C/∂w² = [ −0.076  0 ]
         [  0.076  0 ]
```
BP2, BP3, BP4 o'zgarmaydi, faqat BP1 (δ³ formulasi) o'zgaradi.

**(c)**
```
b³ = 0 + 0.6·0.387                       = 0.232
w³ = [1 + 0.6·0.283, −1 + 0.6·0.104]     = [1.170, −0.938]
b² = [0.5 + 0.6·0.076, −2 − 0.6·0.076]   = [0.546, −2.046]
w² = [ 0.546  −0.5 ]
     [ 0.954   1   ]
```
Bitta qadamdan keyin: quadratic bilan a³ = 0.636, cross-entropy bilan **0.705**. Cross-entropy bilan tarmoq to'g'ri javobga tezroq yaqinlashadi.

### H13 javobi
**(a)** wˡ ning o'lchami (shu qatlam neyronlari) × (oldingi qatlam neyronlari):
```
w²: 4 × 3    b²: 4 × 1    w³: 2 × 4    b³: 2 × 1
Parametrlar: 12 + 4 + 8 + 2 = 26
```
**(b)** Har bir ustun bitta misol, shuning uchun ustunlar soni m = 10:
```
X: 3 × 10    Z², A², δ²: 4 × 10    Z³, δ³: 2 × 10
```
**(c)** δ³·(A²)ᵀ = (2 × 10)·(10 × 4) = **2 × 4**, ya'ni w³ bilan bir xil o'lcham. Transpozitsiya ikki ishni bajaradi: o'lchamlar mos keladi va ko'paytirishda 10 ta misol bo'yicha yig'indi avtomatik hisoblanadi. A² ning o'zi bilan (2 × 10)·(4 × 10) ko'paytirib bo'lmaydi.

**(d)** (w³)ᵀ·δ³ = (4 × 2)·(2 × 10) = 4 × 10, σ'(Z²) bilan bir xil. Shuning uchun ⊙ (element-wise) ko'paytirish mumkin.

**Tekshirish qoidasi:** gradient har doim o'zi tegishli parametr bilan bir xil o'lchamda bo'ladi. O'lcham mos kelmasa, formulada xato bor.

### H14 javobi
**(a), (b)** To'liq isbotlar 14.4-bo'limda. Qisqa reja:
```
BP2:  δˡⱼ = Σₖ (∂C/∂zˡ⁺¹ₖ)·(∂zˡ⁺¹ₖ/∂zˡⱼ)              (chain rule)
      zˡ⁺¹ₖ = Σⱼ wˡ⁺¹ₖⱼ·σ(zˡⱼ) + bˡ⁺¹ₖ  →  ∂zˡ⁺¹ₖ/∂zˡⱼ = wˡ⁺¹ₖⱼ·σ'(zˡⱼ)
      δˡⱼ = Σₖ wˡ⁺¹ₖⱼ·δˡ⁺¹ₖ·σ'(zˡⱼ)                    ■

BP4:  ∂C/∂wˡⱼₖ = Σᵢ (∂C/∂zˡᵢ)·(∂zˡᵢ/∂wˡⱼₖ)
      wˡⱼₖ faqat zˡⱼ da, koeffitsienti aˡ⁻¹ₖ  →  ∂zˡⱼ/∂wˡⱼₖ = aˡ⁻¹ₖ
      ∂C/∂wˡⱼₖ = δˡⱼ·aˡ⁻¹ₖ                             ■
```
Imtihonda har bir qadamni so'z bilan izohlang: "yig'indidan nima uchun bitta had qoladi" degan joy eng ko'p ball beradi.

**(c)** a = 0.99 bo'lsa σ'(z) = 0.99·0.01 ≈ 0.01. BP1/BP2 da δ ga σ'(z) ko'paytuvchi bo'lib kiradi, shuning uchun δ ≈ 0. BP4 bo'yicha kiruvchi og'irliklar gradienti ham ≈ 0. H11 da 2-yashirin neyron (a = 0.119) shu holatga yaqin.

**(d)** BP4: ∂C/∂wˡⱼₖ = aˡ⁻¹ₖ·δˡⱼ = 0·δˡⱼ = 0. Bu og'irlik z ga hech qanday hissa qo'shmagan (0 ga ko'paytirilgan), shuning uchun uni o'zgartirish cost'ga ta'sir qilmaydi. H10(e) dagi w² ning 2-ustuni shunga misol.

<div style="page-break-before: always"></div>

### Variant C: vizual sharh

![H10 tarmoq](figures/f32_vC_network.svg)

**Qanday o'qiladi.** Chapdan o'ngga feedforward: har bir neyron ichida z va a = σ(z). Qirralarda kulrang rangda og'irlik (w), to'q sariq rangda uning gradienti (∂w). Neyronlar ostidagi δ qiymatlari esa o'ngdan chapga, backprop bilan hisoblanadi.

**Shakl va natija.**
- Chiqish a = 0.613, kerakli y = 1. δ³ **manfiy**, ya'ni z³ ni oshirish kerak. Gradient descent manfiy gradientli parametrlarni oshiradi.
- δ²₁ manfiy, δ²₂ musbat. Sababi: birinchi yashirin neyron chiqishga w = +1 bilan, ikkinchisi w = −1 bilan ulangan. Chiqishni oshirish uchun birinchisi faollashishi, ikkinchisi susayishi kerak. Qaysi neyronning δ si qanday ishorali bo'lishini ulanish og'irligining ishorasidan oldindan bilsa bo'ladi.
- x₂ = 0 dan chiquvchi ikkala qirraning gradienti 0. BP4: ∂C/∂w = δ·a(oldingi). Nol kirish o'z og'irliklarini o'zgartira olmaydi.
- Yashirin qatlamning δ lari (0.018) chiqishnikidan (0.092) 5 marta kichik. Har bir qatlam orqali o'tganda gradient σ'(z) ≤ 0.25 ga ko'payadi va kichrayadi. Chuqur tarmoqlarda bu "yo'qolayotgan gradient" muammosiga olib keladi.

**Imtihon uchun.** Hisoblashni boshlashdan oldin ishoralarni taxmin qiling: a < y bo'lsa δ_out < 0. Hisob natijasining ishorasi taxmin bilan mos kelmasa, xatoni qidiring.

![H10 va H12 solishtirish](figures/f33_vC_compare.svg)

**Qanday o'qiladi.** Chapda bir xil tarmoq va bir xil kirish uchun ikki xil cost bilan hisoblangan gradientlar. O'ngda bitta qadamdan keyin tarmoq chiqishi.

**Shakl va natija.**
- To'q sariq ustunlarning hammasi ko'kdan taxminan **4.2 marta** baland. Cross-entropy faqat BP1 ni o'zgartiradi: σ'(z³) = 0.237 ko'paytuvchisi yo'qoladi. Qolgan gradientlar δ³ ga proporsional bo'lgani uchun ular ham bir xil nisbatda kattalashadi.
- O'ng grafikda cross-entropy bilan y = 1 ga ko'proq yaqinlashildi (0.705 va 0.636). Gradient katta bo'lsa, η bir xil bo'lganda ham qadam katta bo'ladi.
- Chiqish 1 ga qanchalik uzoq bo'lsa (neyron to'yingan bo'lsa), bu farq shunchalik katta bo'ladi. J variantidagi H50 da u 22 barobargacha yetadi.

**Imtihon uchun.** Cross-entropy uchun δ_out = a − y, sigmoid hosilasi yo'q. Qolgan formulalar (BP2–BP4) quadratic bilan bir xil.

<div style="page-break-before: always"></div>

### Variant D (Apriori va Decision Tree chuqurroq)

Uy vazifalarida Apriori 3-itemset'da tugaydi, decision tree esa faqat ildizni tanlaydi. Bu variantda Apriori 4-itemset'gacha boradi, MapReduce bilan parallel hisoblanadi va closed/max savollari qo'shiladi. Decision tree to'liq quriladi: ildiz, keyingi daraja va yangi yozuvni sinflash.

### H15. Apriori 4-itemset'gacha [35 ball]
```
T0 = {A, B, C, D}        T3 = {B, C, D}
T1 = {A, B, C, D}        T4 = {A, B, C, D, F}
T2 = {A, C, D, E}        T5 = {A, B, D}
min_sup = 50%, min_conf = 80%
```
- (a) Frequent 1-itemsets (support count bilan).
- (b) C2 va frequent 2-itemsets.
- (c) 3-itemsets: self-join natijasi, nomzodlar va frequent 3-itemsets.
- (d) 4-itemsets: self-join natijasi, pruning, nomzodlar va frequent 4-itemsets. 5-itemset nomzodi bormi?
- (e) Qaysi frequent itemset'lar closed, qaysilari max?
- (f) {A, B, D} dan hosil bo'ladigan barcha qoidalarni yozing. Qaysilari kuchli?

### H16. Apriori MapReduce bilan [15 ball]
H15 dagi ma'lumot ikki Mapper'ga bo'lingan: M0 T0–T2 ni, M1 T3–T5 ni oladi. Bitta Reducer bor. Mapper'larda combine ishlatiladi.
- (a) 1-itemset'larni sanash uchun M0 va M1 chiqishini yozing.
- (b) Reducer chiqishini va L1 ni yozing.
- (c) C2 nomzodlari hamma Mapper'larga yuborilgan (broadcast). C2 ni sanash uchun M0 va M1 chiqishini yozing.
- (d) Reducer chiqishini va L2 ni yozing.
- (e) Nima uchun Mapper'lar "frequent"ligini o'zi hal qila olmaydi?

### H17. Faqat self-join va pruning [10 ball]
Frequent 3-itemsets berilgan:
```
L3 = {A,B,C}, {A,B,D}, {A,C,D}, {A,C,E}, {B,C,D}, {B,C,E}
```
- (a) Self-join natijasi (4-itemsets).
- (b) Pruning'dan keyingi C4. Har bir o'chirilgan nomzod uchun sababni yozing.
- (c) Bu bosqichda bazani o'qish kerakmi?

### H18. Decision Tree to'liq [35 ball]
Sinf belgisi: hired (yes/no).
```
RID  experience  degree  city  hired
1    mid         yes     A     yes
2    junior      no      B     no
3    senior      yes     A     yes
4    junior      yes     A     no
5    mid         no      B     no
6    senior      no      B     yes
7    junior      yes     B     no
8    mid         yes     B     yes
9    senior      no      A     yes
10   junior      no      A     no
11   mid         no      A     no
12   senior      yes     B     yes
```
log₂ jadvali: log₂1 = 0, log₂2 = 1, log₂3 = 1.6, log₂4 = 2, log₂6 = 2.6, log₂12 = 3.6.

- (a) Info(D).
- (b) Gain(experience), Gain(degree), Gain(city).
- (c) Ildiz (root) atributini tanlang. Qaysi tarmoqlar darhol barg (leaf) bo'ladi?
- (d) Qolgan tarmoq uchun keyingi bo'linish atributini toping.
- (e) Daraxtni chizing.
- (f) Yangi nomzod: experience = mid, degree = yes, city = B. hired = ?
- (g) Gain(city) = 0 bo'ldi. Bu nimani bildiradi?

### H19. True/False [10 ball]
- a. Apriori'da Lₖ dagi itemset'lar soni Cₖ dagilardan oshmaydi.
- b. Closed itemset'lardan barcha frequent itemset'larni va ularning support'ini tiklash mumkin.
- c. Max-pattern'lardan barcha frequent itemset'larning aniq support'ini tiklash mumkin.
- d. X → Y ning confidence'i 100% bo'lsa, Y → X ning confidence'i ham 100%.
- e. min_sup oshirilsa, frequent itemset'lar soni kamayadi yoki o'zgarmaydi.
- f. Ikki sinfli masalada entropiya 1 dan katta bo'lishi mumkin.
- g. Information gain manfiy bo'lishi mumkin.
- h. Tarmoqdagi barcha yozuvlar bir sinfga tegishli bo'lsa, u barg bo'ladi.
- i. Har bir yozuvga noyob ID atributi qo'shilsa, uning gain'i eng katta chiqadi, lekin u yaxshi bo'linish atributi emas.
- j. ID3 da kategorik atribut bitta yo'lda (ildizdan bargacha) ikki marta ishlatilishi mumkin.

<div style="page-break-before: always"></div>

### Variant D javoblari

### H15 javobi
6 ta tranzaksiya, support count ≥ 6 × 0.5 = **3**.
```
(a) A:5  B:5  C:5  D:6  E:1 ✗  F:1 ✗          L1 = {A}, {B}, {C}, {D}

(b) C2 = {A,B}, {A,C}, {A,D}, {B,C}, {B,D}, {C,D}
    AB:4  AC:4  AD:5  BC:4  BD:5  CD:5           hammasi ✓ → L2 = C2

(c) Self-join (birinchi element bir xil):
    A: AB+AC → ABC,  AB+AD → ABD,  AC+AD → ACD
    B: BC+BD → BCD
    C: faqat CD
    Pruning: ABC (AB AC BC ✓)  ABD (AB AD BD ✓)  ACD (AC AD CD ✓)  BCD (BC BD CD ✓)
    Nomzodlar = {A,B,C}, {A,B,D}, {A,C,D}, {B,C,D}
    ABC:3 ✓  ABD:4 ✓  ACD:4 ✓  BCD:4 ✓            L3 = hammasi

(d) Self-join (birinchi 2 element bir xil):
    AB: ABC+ABD → ABCD
    AC: faqat ACD,   BC: faqat BCD
    Pruning ABCD: ABC ✓ ABD ✓ ACD ✓ BCD ✓ → qoladi
    C4 = {A,B,C,D},  sanash: T0, T1, T4 = 3 ✓       L4 = {A,B,C,D}
    5-itemset: L4 da bitta itemset, juftlik yo'q → nomzod yo'q. Algoritm tugadi.
```
**(e)** Closed: bir xil support'li super-to'plami yo'q. Max: frequent super-to'plami yo'q.
```
A:5    AD ham 5                 → closed emas
B:5    BD ham 5                 → closed emas
C:5    CD ham 5                 → closed emas
D:6    super-to'plamlari ≤ 5    → CLOSED
AB:4   ABD ham 4                → closed emas
AC:4   ACD ham 4                → closed emas
AD:5   ABD 4, ACD 4             → CLOSED
BC:4   BCD ham 4                → closed emas
BD:5   ABD 4, BCD 4             → CLOSED
CD:5   ACD 4, BCD 4             → CLOSED
ABC:3  ABCD ham 3               → closed emas
ABD:4  ABCD 3                   → CLOSED
ACD:4  ABCD 3                   → CLOSED
BCD:4  ABCD 3                   → CLOSED
ABCD:3 super-to'plami yo'q      → CLOSED va MAX
```
Closed: {D}, {A,D}, {B,D}, {C,D}, {A,B,D}, {A,C,D}, {B,C,D}, {A,B,C,D}. Max: faqat **{A,B,C,D}**.

Max-pattern'dan barcha frequent itemset'lar (ABCD ning 15 ta qism-to'plami) kelib chiqadi, lekin ularning support'ini bilib bo'lmaydi. Closed'lardan esa support ham tiklanadi: masalan, A ning support'i = uni o'z ichiga olgan closed'lar ichida eng katta support = AD:5 → 5.

**(f)** sup{A,B,D} = 4, support = 4/6 = 67%:
```
{A}   → {B,D},  67%,  4/5 = 80%    ✓
{B}   → {A,D},  67%,  4/5 = 80%    ✓
{D}   → {A,B},  67%,  4/6 = 67%    ✗
{A,B} → {D},    67%,  4/4 = 100%   ✓
{A,D} → {B},    67%,  4/5 = 80%    ✓
{B,D} → {A},    67%,  4/5 = 80%    ✓
```
5 ta kuchli qoida. D → AB o'tmaydi: D juda ko'p uchraydi (6 marta), shuning uchun "D bor bo'lsa, AB ham bor" degan xulosa kuchsiz.

### H16 javobi
```
(a) M0 (T0, T1, T2):  <A,3>, <B,2>, <C,3>, <D,3>, <E,1>
    M1 (T3, T4, T5):  <A,2>, <B,3>, <C,2>, <D,3>, <F,1>

(b) Reducer: <A,5>, <B,5>, <C,5>, <D,6>, <E,1>, <F,1>
    min_sup bilan solishtirish → L1 = {A}, {B}, {C}, {D}

(c) M0:  <AB,2>, <AC,3>, <AD,3>, <BC,2>, <BD,2>, <CD,3>
    M1:  <AB,2>, <AC,1>, <AD,2>, <BC,2>, <BD,3>, <CD,2>

(d) Reducer: <AB,4>, <AC,4>, <AD,5>, <BC,4>, <BD,5>, <CD,5>
    L2 = hammasi (barchasi ≥ 3)
```
**(e)** Har bir Mapper bazaning faqat bir qismini ko'radi. Masalan, M0 da B ning soni 2 (< 3), lekin jami 5. Mahalliy son kichik bo'lgani uchun uni tashlab yuborsak, frequent itemset yo'qoladi. Shuning uchun Mapper faqat sanaydi, min_sup bilan solishtirishni Reducer jami son bilan bajaradi.

### H17 javobi
**(a)** Birinchi 2 elementi bir xil bo'lganlar birlashadi:
```
AB: ABC + ABD → ABCD
AC: ACD + ACE → ACDE
BC: BCD + BCE → BCDE
Self-join natijasi: {A,B,C,D}, {A,C,D,E}, {B,C,D,E}
```
**(b)**
```
ABCD: ABC ✓  ABD ✓  ACD ✓  BCD ✓          → qoladi
ACDE: ACD ✓  ACE ✓  ADE ✗                 → o'chiriladi (ADE ∉ L3)
BCDE: BCD ✓  BCE ✓  BDE ✗                 → o'chiriladi (BDE ∉ L3)
C4 = {A,B,C,D}
```
Bitta yetishmaydigan qism-to'plam topilsa, qolganlarini tekshirish shart emas.

**(c)** Yo'q. Self-join va pruning faqat L3 ro'yxatidan foydalanadi. Bazani o'qish (sanash) keyingi qadam, u faqat qolgan nomzod {A,B,C,D} uchun kerak. Pruning'ning foydasi shunda: bazani o'qish eng qimmat amal.

### H18 javobi
**(a)** yes = 6, no = 6:
```
Info(D) = −0.5·log₂0.5 − 0.5·log₂0.5 = 1
```
**(b)** 6 ta yozuvli (4:2) guruh entropiyasi:
```
Info(4,2) = −(4/6)·(log₂4 − log₂6) − (2/6)·(log₂2 − log₂6)
          = (2/3)·(2.6 − 2) + (1/3)·(2.6 − 1) = 0.4 + 0.533 = 0.933     (aniq: 0.918)

experience: junior 4 ta (0 yes, 4 no) → 0
            mid    4 ta (2 yes, 2 no) → 1
            senior 4 ta (4 yes, 0 no) → 0
Info_experience(D) = (4/12)·0 + (4/12)·1 + (4/12)·0 = 0.333

degree:     yes 6 ta (4 yes, 2 no) → 0.933
            no  6 ta (2 yes, 4 no) → 0.933
Info_degree(D) = 0.5·0.933 + 0.5·0.933 = 0.933                         (aniq: 0.918)

city:       A 6 ta (3 yes, 3 no) → 1
            B 6 ta (3 yes, 3 no) → 1
Info_city(D) = 1

Gain(experience) = 1 − 0.333 = 0.667
Gain(degree)     = 1 − 0.933 = 0.067                                   (aniq: 0.082)
Gain(city)       = 1 − 1     = 0
```
**(c)** Ildiz: **experience** (eng katta gain). junior (hammasi no) va senior (hammasi yes) tarmoqlari sof, ular darhol barg bo'ladi: junior → **no**, senior → **yes**.

**(d)** mid tarmog'i: RID 1, 5, 8, 11 (2 yes, 2 no), Info = 1. experience endi ro'yxatdan chiqarilgan.
```
degree: yes → RID 1, 8  (2 yes, 0 no) → 0
        no  → RID 5, 11 (0 yes, 2 no) → 0
Info_degree = 0     Gain(degree) = 1 − 0 = 1

city:   A → RID 1, 11 (1 yes, 1 no) → 1
        B → RID 5, 8  (1 yes, 1 no) → 1
Info_city = 1       Gain(city) = 1 − 1 = 0
```
Keyingi bo'linish: **degree**. Ikkala tarmoq ham sof, daraxt tugadi.

**(e)**
```
                experience?
           /         |          \
       junior       mid        senior
         |           |            |
        NO       degree?         YES
                 /      \
               yes       no
                |         |
               YES        NO
```
**(f)** experience = mid → degree = yes → **hired = yes**. city daraxtda yo'q, shuning uchun uning qiymati natijaga ta'sir qilmaydi.

**(g)** City bo'yicha bo'lganda har bir guruhda yes/no nisbati butun ma'lumotdagi bilan bir xil (3:3). Ya'ni city sinf haqida hech qanday ma'lumot bermaydi. Shuning uchun u daraxtga umuman kirmadi.

### H19 javobi
| | Javob | Izoh |
|---|---|---|
| a | **T** | Lₖ — Cₖ ning min_sup dan o'tgan qismi, shuning uchun Lₖ ⊆ Cₖ. |
| b | **T** | Har bir frequent itemset'ning support'i = uni o'z ichiga olgan closed itemset'lar ichida eng kattasi (H15(e)). |
| c | **F** | Max-pattern'lar faqat qaysi itemset'lar frequent ekanini aytadi, aniq support'ni emas. |
| d | **F** | conf(X→Y) = sup(X∪Y)/sup(X), conf(Y→X) = sup(X∪Y)/sup(Y). H15(f) da AB → D 100%, D → AB esa 67%. |
| e | **T** | Chegara oshsa, avval o'tgan itemset'lar o'tmay qolishi mumkin, yangilari esa qo'shilmaydi. |
| f | **F** | Ikki sinfda eng katta entropiya 1, u 50/50 bo'lganda bo'ladi. (m sinfda maksimum log₂m.) |
| g | **F** | Bo'lingandan keyin o'rtacha entropiya oshmaydi, shuning uchun Gain ≥ 0. Eng yomon holda 0 (H18 dagi city). |
| h | **T** | Bu to'xtash shartlaridan biri. Barg o'sha sinf bilan belgilanadi. |
| i | **T** | Har bir guruhda bitta yozuv bo'ladi → Info_ID = 0, gain maksimal. Lekin yangi yozuvni sinflashga foydasi yo'q (overfitting). |
| j | **F** | Kategorik atribut ishlatilgandan keyin shu yo'l uchun atributlar ro'yxatidan o'chiriladi (H18(d) da experience). |

<div style="page-break-before: always"></div>

### Variant D: vizual sharh

![H15 lattice](figures/f34_vD_lattice.svg)

**Qanday o'qiladi.** Har bir katak itemset va uning support count'i. Yuqoridan pastga itemset'lar kattalashadi, chiziqlar itemset'ni uning bitta elementi kam qism-to'plami bilan bog'laydi. Kulrang — infrequent, ko'k — frequent, yashil hoshiya — closed, to'q sariq — closed va max.

**Shakl va natija.**
- Pastga tushgan sari sonlar **kamayadi yoki o'zgarmaydi**: D:6 → AD:5 → ABD:4 → ABCD:3. Bu Apriori xossasi.
- Itemset'ning soni pastdagi biror qo'shnisining soni bilan **teng** bo'lsa, u closed emas: A:5 va AD:5 bir xil, shuning uchun A ko'k qoladi. Pastdagi barcha qo'shnilardan qat'iy katta bo'lsa (AD:5 > ABD:4, ACD:4), closed.
- Max — pastida frequent qo'shnisi yo'q itemset. Panjarada bu eng pastki frequent kataklar. Bu yerda faqat bitta: ABCD.
- E va F birinchi qatordayoq kulrang, ularning pastida hech narsa yo'q. Infrequent itemset'ning barcha super-to'plamlari ham infrequent.

**Imtihon uchun.** Closed'ni tekshirish uchun faqat **bitta element ortiq** super-to'plamlarga qarash kifoya. Har bir frequent itemset uchun "pastdagi qo'shnilar ichida xuddi shu son bormi?" degan savolni bering.

![H18 daraxt](figures/f35_vD_tree.svg)

**Qanday o'qiladi.** Har bir tugunda o'sha tugunga tushgan yozuvlarning sinf taqsimoti: yashil yes, to'q sariq no. Ildizda 6 : 6, bo'linishdan keyin har bir tarmoq alohida ko'rsatilgan.

**Shakl va natija.**
- Ildizdagi chiziq teng bo'lingan (Info = 1). experience bo'yicha bo'lingandan keyin uchta tarmoqdan ikkitasi **bir rangli** bo'ldi: bu katta gain (0.667) degani.
- O'rtadagi (mid) tugun hali aralash (2 : 2). Shu tugun uchun yana bo'linish kerak. degree uni ikkita bir rangli tugunga ajratdi, shuning uchun gain = 1 (maksimal).
- Barglar to'liq bir rangli bo'lsa, daraxt training ma'lumotda 100% to'g'ri. city daraxtda yo'q: u hech bir tugunda ranglar nisbatini o'zgartirmaydi (gain = 0).

**Imtihon uchun.** Bo'linishdan keyin bolalar tugunlari ota tugunga qaraganda "tozaroq" (bir rangga yaqinroq) bo'lishi kerak. Barcha bolalar otasi bilan bir xil nisbatda bo'lsa, gain = 0.

<div style="page-break-before: always"></div>

### Variant E (MapReduce va AdaBoost chuqurroq)

Uy vazifalarida PageRank'ning ikkinchi qismi tashlab yuboriladi, AdaBoost esa ikki raundda tugaydi. Bu variantda PageRank to'liq formula bilan hisoblanadi. Combine, matritsa ko'paytirish va o'rtacha qiymat kabi MapReduce masalalari ham bor. AdaBoost uch raund davom etadi: rad etilgan model, ovoz og'irliklari va ensemble ovoz berish bilan.

### H20. Word Count va Combine [15 ball]
```
Mashina 1:  "big data cloud",   "data cloud data"
Mashina 2:  "cloud big",        "map reduce data big"
```
Ikkita Reducer bor: R0 birinchi harfi 'a'–'m' bo'lgan kalitlarni, R1 qolganlarini oladi.
- (a) Har bir mashinada Map nechta juftlik chiqaradi?
- (b) Combine'dan keyin har bir mashina chiqishini yozing.
- (c) Combine tarmoq orqali uzatishni necha foizga kamaytirdi?
- (d) R0 va R1 ning kirishi (kalit, qiymatlar ro'yxati) va chiqishini yozing.

### H21. PageRank, to'liq formula [20 ball]
```
A → B, C        B → C        C → A, B
r_i = d·Σ (r_j / c_j) + (1 − d)/|D|,     d = 0.85,  boshlang'ich r = 1/3
```
4 xonagacha yaxlitlang.
- (a) (1 − d)/|D| ni va har bir sahifaning chiquvchi linklari sonini toping.
- (b) 1-iteratsiya: Map chiqishlari va r_A, r_B, r_C.
- (c) 2-iteratsiya: r_A, r_B, r_C.
- (d) Har iteratsiyada PageRank'lar yig'indisini tekshiring. Uy vazifasidagi "ikkinchi qismsiz" variantdan farqi nima?
- (e) Nima uchun r_B ikkala iteratsiyada ham o'zgarmadi?

### H22. Matritsa ko'paytirish MapReduce bilan [15 ball]
```
A = [  1  0  2 ]        B = [ 3  1 ]
    [ −1  3  1 ]            [ 2  1 ]
                            [ 1  0 ]
```
C = A·B (2 × 2).
- (a) A₁₂ = 0 va B₃₁ = 1 elementlari uchun Map chiqishlarini yozing.
- (b) Map jami nechta juftlik chiqaradi?
- (c) Kalit (2, 1) uchun Reducer kirishi va chiqishi.
- (d) C ni to'liq toping.

### H23. Combine qachon ishlaydi? [10 ball]
Har bir yozuv: (shahar, harorat).
```
M0:  (Toshkent, 30), (Samarqand, 28), (Toshkent, 34), (Buxoro, 36)
M1:  (Toshkent, 35), (Buxoro, 38), (Samarqand, 26), (Samarqand, 30)
```
- (a) Har bir shahar uchun **maksimal** haroratni combine bilan toping: Combine chiqishlari va Reduce natijasi.
- (b) Toshkent uchun **o'rtacha** harorat: combine har bir mashinada o'rtachani hisoblasa, natija qanday chiqadi? To'g'ri javob qancha?
- (c) O'rtachani to'g'ri hisoblash uchun Combine nimani chiqarishi kerak? Uch shahar uchun ham yozing.

### H24. AdaBoost, 3 raund va ensemble [35 ball]
d = 4, boshlang'ich og'irliklar 0.25. Oraliq qiymatlarni 4 xonagacha, natijalarni 3 xonagacha yaxlitlang. Ovoz og'irligi: log((1 − error)/error), natural log.

1-raund: D1 = (X1, X2, X3, X3). M1 X2 ni noto'g'ri, qolganlarini to'g'ri klassifikatsiya qildi.
- (a) error(M1), normallashtirishdan oldingi va keyingi og'irliklar.

2-raund: D2 = (X2, X4, X4, X2). M2 X4 ni noto'g'ri, X2 ni to'g'ri klassifikatsiya qildi.
- (b) error(M2) ni toping. Model qabul qilinadimi?

2-raund (qayta): D2 = (X1, X2, X4, X4). M2 X1 ni noto'g'ri, qolganlarini to'g'ri klassifikatsiya qildi.
- (c) error(M2), normallashtirishdan oldingi va keyingi og'irliklar.

3-raund: D3 = (X1, X2, X3, X3). M3 X2 ni noto'g'ri, qolganlarini to'g'ri klassifikatsiya qildi.
- (d) error(M3), normallashtirishdan oldingi va keyingi og'irliklar.
- (e) M1, M2, M3 ning ovoz og'irliklarini toping. Yordam: ln 3 = 1.099, ln 7 = 1.946, ln 5.667 = 1.735.
- (f) Yangi yozuv X uchun M1 → yes, M2 → no, M3 → yes. Ensemble javobi qanday?
- (g) Eng kuchli model qaysi? Nima uchun u yolg'iz qaror qabul qila olmadi?

### H25. True/False [10 ball]
- a. Combine Reduce bajaradigan ishni har bir mashinada oldindan bajaradi va tarmoq trafigini kamaytiradi.
- b. Combine har qanday Reduce funksiyasi uchun ishlatilishi mumkin.
- c. MapReduce'da bir xil kalitli barcha juftliklar bitta Reducer'ga boradi.
- d. To'liq PageRank formulasi bilan barcha sahifalar PageRank'lari yig'indisi har iteratsiyada 1 bo'lib qoladi.
- e. Kiruvchi linki yo'q sahifaning PageRank'i 0 bo'ladi (to'liq formula bilan).
- f. Matritsa ko'paytirishda A ning har bir elementi B ning ustunlari soni (m) marta yuboriladi.
- g. AdaBoost'da error(Mᵢ) = 0.5 bo'lgan modelning ovoz og'irligi 0.
- h. AdaBoost'da Dᵢ ga ikki marta tushgan va ikkala safar xato klassifikatsiya qilingan yozuvning og'irligi error'ga ikki marta qo'shiladi.
- i. Normallashtirishdan keyin xato klassifikatsiya qilingan yozuvlarning og'irligi oshadi.
- j. Bagging'da ham har bir modelning ovozi uning aniqligiga qarab og'irlanadi.

<div style="page-break-before: always"></div>

### Variant E javoblari

### H20 javobi
**(a)** Har bir so'z uchun bitta (so'z, 1) juftligi:
```
Mashina 1: 3 + 3 = 6 juftlik      Mashina 2: 2 + 4 = 6 juftlik      Jami: 12
```
**(b)**
```
Mashina 1: <big,1>, <data,3>, <cloud,2>                       → 3 juftlik
Mashina 2: <cloud,1>, <big,2>, <map,1>, <reduce,1>, <data,1>  → 5 juftlik
```
**(c)** 12 o'rniga 8 juftlik: (12 − 8)/12 = **33.3%** kam.

**(d)**
```
R0 kirishi:  <big, [1, 2]>, <cloud, [2, 1]>, <data, [3, 1]>, <map, [1]>
R0 chiqishi: <big, 3>, <cloud, 3>, <data, 4>, <map, 1>
R1 kirishi:  <reduce, [1]>
R1 chiqishi: <reduce, 1>
```
Reducer'lar o'rtasida yuk teng taqsimlanmagan: R0 ga 4 ta kalit, R1 ga bitta. Haqiqiy tizimlarda kalit xesh (hash) bo'yicha taqsimlanadi.

### H21 javobi
**(a)** (1 − d)/|D| = 0.15/3 = **0.05**. Chiquvchi linklar: c_A = 2, c_B = 1, c_C = 2.

**(b) 1-iteratsiya.** Map: har bir sahifa r/c ni qo'shnilariga yuboradi.
```
A: <B, 0.3333/2 = 0.1667>, <C, 0.1667>
B: <C, 0.3333/1 = 0.3333>
C: <A, 0.3333/2 = 0.1667>, <B, 0.1667>

r_A = 0.05 + 0.85·0.1667              = 0.05 + 0.1417 = 0.1917
r_B = 0.05 + 0.85·(0.1667 + 0.1667)   = 0.05 + 0.2833 = 0.3333
r_C = 0.05 + 0.85·(0.1667 + 0.3333)   = 0.05 + 0.4250 = 0.4750
```
**(c) 2-iteratsiya**
```
r_A = 0.05 + 0.85·(0.4750/2)                  = 0.05 + 0.2019 = 0.2519
r_B = 0.05 + 0.85·(0.1917/2 + 0.4750/2)       = 0.05 + 0.2833 = 0.3333
r_C = 0.05 + 0.85·(0.1917/2 + 0.3333)         = 0.05 + 0.3648 = 0.4148
```
**(d)**
```
1-iteratsiya: 0.1917 + 0.3333 + 0.4750 = 1.0000 ✓
2-iteratsiya: 0.2519 + 0.3333 + 0.4148 = 1.0000 ✓
```
To'liq formulada (1 − d)/|D| qismi "yo'qolgan" 15% ni qaytaradi, shuning uchun yig'indi 1 bo'lib qoladi. Uy vazifasida bu qism tashlab yuborilgani uchun yig'indi har siklda 0.8 marta kamaygan (40 → 32 → 25.6).

**(e)** B ga A va C ning yarim ovozlari keladi: r_B = 0.05 + 0.85·(r_A + r_C)/2. r_A + r_C = 1 − r_B bo'lgani uchun r_B = 0.05 + 0.425·(1 − r_B). Bu tenglamaning yechimi r_B = 1/3, boshlang'ich qiymat ham 1/3 edi. Iteratsiyalar davom etsa, A ≈ 0.234, C ≈ 0.433 ga yaqinlashadi, B esa 0.333 da qoladi.

### H22 javobi
**(a)** n = 2 (A ning qatorlari), m = 2 (B ning ustunlari).
```
A₁₂ = 0 (i = 1, j = 2):  k = 1, 2 bo'yicha  →  <(1,1), (A, 2, 0)>,  <(1,2), (A, 2, 0)>
B₃₁ = 1 (j = 3, k = 1):  i = 1, 2 bo'yicha  →  <(1,1), (B, 3, 1)>,  <(2,1), (B, 3, 1)>
```
**(b)** A ning 6 ta elementi m = 2 martadan, B ning 6 ta elementi n = 2 martadan: 6·2 + 6·2 = **24** juftlik.

**(c)**
```
Kirish:  <(2,1), [(A,1,−1), (A,2,3), (A,3,1), (B,1,3), (B,2,2), (B,3,1)]>
j bo'yicha juftlash:  j=1: −1·3 = −3   j=2: 3·2 = 6   j=3: 1·1 = 1
Chiqish: <(2,1), −3 + 6 + 1 = 4>
```
**(d)**
```
C₁₁ = 1·3 + 0·2 + 2·1 = 5        C₁₂ = 1·1 + 0·1 + 2·0 = 1
C₂₁ = −1·3 + 3·2 + 1·1 = 4       C₂₂ = −1·1 + 3·1 + 1·0 = 2
C = [ 5  1 ]
    [ 4  2 ]
```

### H23 javobi
**(a)** Maksimum assotsiativ va kommutativ, shuning uchun combine to'g'ri ishlaydi:
```
M0 combine: <Toshkent, 34>, <Samarqand, 28>, <Buxoro, 36>
M1 combine: <Toshkent, 35>, <Buxoro, 38>, <Samarqand, 30>
Reduce:     <Buxoro, 38>, <Samarqand, 30>, <Toshkent, 35>
```
**(b)**
```
Noto'g'ri:  M0 → avg(30, 34) = 32,   M1 → avg(35) = 35,   Reduce → avg(32, 35) = 33.5
To'g'ri:    (30 + 34 + 35)/3 = 99/3 = 33
```
Xato shundan kelib chiqadi: M0 dagi o'rtacha 2 ta qiymatdan, M1 dagisi 1 ta qiymatdan olingan, lekin Reduce ularga teng og'irlik beradi.

**(c)** Combine (yig'indi, son) juftligini chiqaradi, Reduce Σyig'indi / Σson ni hisoblaydi:
```
M0 combine: <Toshkent, (64, 2)>, <Samarqand, (28, 1)>, <Buxoro, (36, 1)>
M1 combine: <Toshkent, (35, 1)>, <Samarqand, (56, 2)>, <Buxoro, (38, 1)>
Reduce:     Toshkent  (64 + 35)/(2 + 1) = 33
            Samarqand (28 + 56)/(1 + 2) = 28
            Buxoro    (36 + 38)/(1 + 1) = 37
```

### H24 javobi
**(a) 1-raund**
```
error(M1) = w(X2) = 0.25          error/(1 − error) = 0.25/0.75 = 0.3333
X1: to'g'ri    → 0.25 × 0.3333 = 0.0833
X2: xato       → 0.25
X3: to'g'ri    → 0.0833                    (2 marta tushgan, 1 marta ko'paytiriladi)
X4: D1 da yo'q → 0.25
Yig'indi: eski 1, yangi 0.6667
Normallashtirish: X1 = 0.125   X2 = 0.375   X3 = 0.125   X4 = 0.375
```
**(b)** D2 da X4 **ikki marta** bor va ikkalasi ham xato:
```
error(M2) = w(X4) + w(X4) = 0.375 + 0.375 = 0.75 > 0.5
```
Model **rad etiladi**: og'irliklar o'zgarmaydi, D2 qaytadan tanlanadi.

**(c) 2-raund (qayta)**
```
error(M2) = w(X1) = 0.125         error/(1 − error) = 0.125/0.875 = 0.1429
X1: xato       → 0.125
X2: to'g'ri    → 0.375 × 0.1429 = 0.0536
X3: D2 da yo'q → 0.125
X4: to'g'ri    → 0.375 × 0.1429 = 0.0536
Yig'indi: eski 1, yangi 0.125 + 0.0536 + 0.125 + 0.0536 = 0.3571
Normallashtirish: X1 = 0.35   X2 = 0.15   X3 = 0.35   X4 = 0.15
```
**(d) 3-raund**
```
error(M3) = w(X2) = 0.15          error/(1 − error) = 0.15/0.85 = 0.1765
X1: to'g'ri    → 0.35 × 0.1765 = 0.0618
X2: xato       → 0.15
X3: to'g'ri    → 0.35 × 0.1765 = 0.0618
X4: D3 da yo'q → 0.15
Yig'indi: eski 1, yangi 0.0618 + 0.15 + 0.0618 + 0.15 = 0.4235
Normallashtirish: X1 = 0.146   X2 = 0.354   X3 = 0.146   X4 = 0.354
```
**(e)**
```
M1: ln((1 − 0.25)/0.25)   = ln 3     = 1.099
M2: ln((1 − 0.125)/0.125) = ln 7     = 1.946
M3: ln((1 − 0.15)/0.15)   = ln 5.667 = 1.735
```
Rad etilgan model (error = 0.75) ovoz bermaydi.

**(f)**
```
yes: M1 + M3 = 1.099 + 1.735 = 2.834
no : M2      = 1.946
Ensemble javobi: yes
```
**(g)** M2 eng kuchli (error eng kichik, ovozi 1.946). Lekin M1 va M3 birgalikda undan kuchliroq: 2.834 > 1.946. Ensemble'ning ma'nosi shu: bitta eng yaxshi model emas, barcha modellarning og'irlangan ovozi qaror qiladi.

### H25 javobi
| | Javob | Izoh |
|---|---|---|
| a | **T** | Combine — mashina ichidagi "kichik Reduce" (H20 da 33% kam trafik). |
| b | **F** | Faqat assotsiativ va kommutativ amallar uchun (yig'indi, max, min). O'rtacha uchun to'g'ridan-to'g'ri ishlamaydi (H23(b)). |
| c | **T** | Shuffle bosqichi bir xil kalitlarni bitta Reducer'ga yig'adi, aks holda yakuniy natijani hisoblab bo'lmaydi. |
| d | **T** | (1 − d)/\|D\| qismi bilan yig'indi 1 bo'lib qoladi (H21(d)). |
| e | **F** | Hech kim link bermasa ham, (1 − d)/\|D\| qismi qoladi: r = 0.15/\|D\| > 0. |
| f | **T** | A_ij natijaning i-qatoridagi barcha m ta katakda kerak (H22(b)). |
| g | **T** | ln((1 − 0.5)/0.5) = ln 1 = 0. Bunday model tanga tashlashdan yaxshi emas. |
| h | **T** | error = Σ Dᵢ dagi har bir element bo'yicha (H24(b) da 0.375 + 0.375). |
| i | **T** | To'g'rilar error/(1 − error) < 1 ga ko'paytiriladi, xatolar o'zgarmaydi. Normallashtirishdan keyin xatolarning ulushi oshadi. |
| j | **F** | Bagging'da barcha modellar teng ovoz beradi. Og'irlangan ovoz — boosting (AdaBoost) xususiyati. |

<div style="page-break-before: always"></div>

### Variant E: vizual sharh

![H21 PageRank](figures/f36_vE_pagerank.svg)

**Qanday o'qiladi.** Chapda uchta sahifaning PageRank'i iteratsiyalar bo'yicha. O'ngda barcha PageRank'lar yig'indisi ikki xil formula bilan.

**Shakl va natija.**
- Chiziqlar dastlab **tebranadi** (C: 0.333 → 0.475 → 0.415), keyin gorizontal bo'lib qoladi. Gorizontal chiziq yaqinlashganini (converge) bildiradi, iteratsiyalarni to'xtatish mumkin.
- B ning chizig'i boshidan oxirigacha tekis: uning boshlang'ich qiymati (1/3) allaqachon muvozanat nuqtasi edi.
- Eng ko'p ovoz olgan C eng yuqorida: unga A ning yarmi va B ning **butun** ovozi keladi.
- O'ng grafik: to'liq formulada yig'indi doim 1 (yashil chiziq). (1 − d)/|D| qismisiz yig'indi har siklda 0.85 marta kamayib, nolga intiladi. Qiymatlar nolga tushsa ham, tartibi bir xil qoladi.

**Imtihon uchun.** Har bir iteratsiyadan keyin yig'indini tekshiring: to'liq formulada aynan 1 chiqishi kerak (yaxlitlash xatosi ±0.0001 bo'lishi mumkin).

![H24 AdaBoost](figures/f37_vE_adaboost.svg)

**Qanday o'qiladi.** Chapda yozuvlarning og'irligi raundlar bo'yicha. X1 va X3 ning og'irligi har doim bir xil, X2 va X4 niki ham bir xil, shuning uchun ikkita chiziq bor. Kulrang ustun rad etilgan raund. O'ngda X uchun yakuniy ovoz berish: yes uchun M1 va M3 ning ovozlari bir-birining ustiga qo'yilgan.

**Shakl va natija.**
- Chiziqlar **arra tishiga** o'xshab almashinadi: raundda xato qilingan yozuv ko'tariladi, to'g'ri topilgani pasayadi. Keyingi model "qiyin" yozuvlarga ko'proq e'tibor beradi.
- Kulrang raundda chiziqlar **tekis**: error = 0.75 > 0.5, model rad etildi va og'irliklar o'zgarmadi.
- O'ng grafikda eng uzun bitta ustun (M2: 1.946) yolg'iz o'zi yutolmaydi, chunki M1 va M3 ning ovozlari birgalikda 2.834. Ensemble eng yaxshi modelning emas, og'irlangan ko'pchilikning qarorini qabul qiladi.

**Imtihon uchun.** Ovoz og'irligi ln((1 − e)/e): error kichik bo'lsa ovoz katta. error = 0.5 da ovoz 0, shuning uchun 0.5 dan katta error'li model qabul qilinmaydi.

<div style="page-break-before: always"></div>

### Variant F (Neyron tarmoqlar, Least Squares va Gradient Descent)

HW2 dagi least squares masalasi faqat a va b ni topishni so'raydi. Bu variantda qoldiqlar, cost va gradient descent bilan yechish ham bor. Shuningdek forward pass, belgilashlar (wˡⱼₖ), o'lchamlar va learning rate tanlovi bo'yicha masalalar berilgan.

### H26. Least Squares va qoldiqlar [20 ball]
Ma'lumot: (0, 1), (1, 3), (2, 4), (3, 4), (4, 6). Model y = ax + b, C = Σ(yᵢ − (axᵢ + b))².
- (a) Cost'ni minimallashtiradigan 2 ta chiziqli tenglamani yozing.
- (b) a va b ni toping.
- (c) Har bir nuqta uchun qoldiq rᵢ = yᵢ − (axᵢ + b) ni va minimal C ni toping.
- (d) Qoldiqlar yig'indisi qancha? Bu tasodifmi?
- (e) Boshqa chiziq y = x + 1.5 uchun C ni toping va solishtiring.
- (f) x = 6 bo'lganda y qancha?

### H27. Least Squares'ni gradient descent bilan yechish [20 ball]
Ma'lumot: (1, 1), (2, 3), (3, 5). C(a, b) = Σ(yᵢ − (axᵢ + b))². Boshlanish a = 0, b = 0.
- (a) ∂C/∂a va ∂C/∂b formulalarini yozing.
- (b) η = 0.02 bilan bitta qadam: gradient, yangi a va b, yangi C.
- (c) Ikkinchi qadam (η = 0.02): yangi a, b va C.
- (d) η = 0.1 bilan birinchi qadamni bajaring. Nima bo'ldi?
- (e) Aniq yechimni normal tenglamalar bilan toping. Gradient descent qayerga yaqinlashadi?

### H28. Forward pass va cost [20 ball]
2-3-2 tarmoq, sigmoid.
```
w² = [ 1   0 ]    b² = [ 0 ]    w³ = [  1  1  −2 ]    b³ = [ 0 ]
     [ 0  −1 ]         [ 1 ]         [ −1  0   2 ]         [ 0 ]
     [ 1  −1 ]         [ 1 ]
x = (1, 2),  y = (1, 0)

z :  −1     0     1      0.269
σ :  0.269  0.5   0.731  0.567
```
- (a) w² va w³ ning o'lchamlari? w³₁₃ = −2 qaysi neyrondan qaysi neyronga og'irlik?
- (b) z² va a² ni toping.
- (c) z³ va a³ ni toping.
- (d) Bu misol uchun cost Cₓ = ½·‖y − a³‖² ni toping.
- (e) Tarmoq qaysi chiqishda ko'proq adashgan?

### H29. Gradient descent va learning rate [15 ball]
C(v₁, v₂) = v₁² + 3v₂², boshlanish v = (2, 1).
- (a) ∇C ni yozing.
- (b) η = 0.1 bilan 2 qadam: har qadamda v va C.
- (c) η = 0.4 bilan 2 qadam: har qadamda v va C. Nima bo'ldi?
- (d) v₂ yo'nalishida yaqinlashish uchun η qanday bo'lishi kerak?

### H30. Tushunchalar [15 ball]
- (a) MNIST uchun 784-30-10 tarmoq. w², b², w³, b³ ning o'lchamlari va jami parametrlar soni?
- (b) Nima uchun kirish qatlamida 784 ta, chiqishda 10 ta neyron?
- (c) "7" raqami uchun kerakli chiqish vektori y(x) qanday?
- (d) σ'(0), σ'(2), σ'(−2) ni toping (σ(2) = 0.881). Qaysi holatda neyron tezroq o'rganadi?
- (e) Nima uchun step funksiya o'rniga sigmoid ishlatiladi?

### H31. True/False [10 ball]
- a. Least squares'da qoldiqlar yig'indisi (bias bor modelda) har doim 0.
- b. Least squares qoldiqlarning absolyut qiymatlari yig'indisini minimallashtiradi.
- c. Gradient descent'da Δv = −η·∇C tanlansa, yetarlicha kichik η uchun C kamayadi.
- d. Learning rate qancha katta bo'lsa, minimumga shuncha tez yetiladi.
- e. wˡⱼₖ — l-qatlamdagi j-neyrondan (l+1)-qatlamdagi k-neyronga og'irlik.
- f. wˡ matritsasining o'lchami (l-qatlam neyronlari) × ((l−1)-qatlam neyronlari).
- g. σ(−z) = 1 − σ(z).
- h. σ'(z) ning eng katta qiymati z = 0 da va u 0.5 ga teng.
- i. Cost C(w, b) = (1/2n)·Σ‖y(x) − a‖² hamma misollar to'g'ri bashorat qilinganda 0 ga teng.
- j. MNIST'da training va test rasmlarni bir xil odamlar yozgan.

<div style="page-break-before: always"></div>

### Variant F javoblari

### H26 javobi
**(a)**
```
Σx = 10    Σy = 18    Σx² = 0+1+4+9+16 = 30    Σxy = 0+3+8+12+24 = 47    n = 5

a·Σx² + b·Σx = Σxy   →   30a + 10b = 47     ... (1)
a·Σx  + b·n  = Σy    →   10a +  5b = 18     ... (2)
```
**(b)** (2) × 2: 20a + 10b = 36. (1) dan ayiramiz: 10a = 11 → **a = 1.1**. (2) ga: 11 + 5b = 18 → **b = 1.4**.

**(c)**
```
x   y   1.1x + 1.4   r = y − ŷ    r²
0   1   1.4          −0.4         0.16
1   3   2.5           0.5         0.25
2   4   3.6           0.4         0.16
3   4   4.7          −0.7         0.49
4   6   5.8           0.2         0.04
                     Σr = 0       C = 1.10
```
**(d)** Σr = 0, bu tasodif emas. Ikkinchi tenglama ∂C/∂b = −2·Σrᵢ = 0 dan kelib chiqqan. Ya'ni eng yaxshi chiziq nuqtalarning "o'rtasidan" o'tadi: musbat va manfiy qoldiqlar muvozanatlashadi.

**(e)** y = x + 1.5: qoldiqlar −0.5, 0.5, 0.5, −0.5, 0.5 → C = 5 × 0.25 = **1.25 > 1.10**. Bu chiziq ham ma'lumotga yaqin ko'rinadi, lekin least squares chizig'idan yomonroq. Boshqa hech qanday chiziq 1.10 dan kichik C bermaydi.

**(f)** y(6) = 1.1·6 + 1.4 = **8**

### H27 javobi
**(a)** rᵢ = yᵢ − axᵢ − b deb belgilaymiz:
```
∂C/∂a = −2·Σ xᵢ·rᵢ          ∂C/∂b = −2·Σ rᵢ
```
**(b)** a = b = 0 da r = y = (1, 3, 5), C = 1 + 9 + 25 = 35.
```
∂C/∂a = −2·(1·1 + 2·3 + 3·5) = −2·22 = −44
∂C/∂b = −2·(1 + 3 + 5)       = −2·9  = −18
a = 0 − 0.02·(−44) = 0.88       b = 0 − 0.02·(−18) = 0.36
ŷ = (1.24, 2.12, 3.00)   r = (−0.24, 0.88, 2.00)
C = 0.0576 + 0.7744 + 4 = 4.832          (35 → 4.832)
```
**(c)**
```
∂C/∂a = −2·(1·(−0.24) + 2·0.88 + 3·2.00) = −2·7.52 = −15.04
∂C/∂b = −2·(−0.24 + 0.88 + 2.00)        = −2·2.64 = −5.28
a = 0.88 + 0.02·15.04 = 1.1808          b = 0.36 + 0.02·5.28 = 0.4656
C = 1.4318                              (4.832 → 1.432)
```
**(d)** η = 0.1: a = 0 + 0.1·44 = 4.4, b = 0 + 0.1·18 = 1.8.
```
ŷ = (6.2, 10.6, 15.0)   r = (−5.2, −7.6, −10)
C = 27.04 + 57.76 + 100 = 184.8          (35 → 184.8, oshdi!)
```
Qadam juda katta: minimumdan o'tib ketdik. Keyingi qadamda C = 997 bo'ladi, ya'ni jarayon uzoqlashib ketadi (diverge).

**(e)**
```
Σx = 6   Σy = 9   Σx² = 14   Σxy = 22   n = 3
14a + 6b = 22     6a + 3b = 9   →  (2)×2: 12a + 6b = 18  →  2a = 4  →  a = 2,  b = −1
```
Nuqtalar aynan y = 2x − 1 chizig'ida yotadi, shuning uchun minimal C = 0. η = 0.02 bilan gradient descent (a, b) → (2, −1) ga yaqinlashadi. Ikkita qadamda a 0 → 0.88 → 1.18 bo'ldi.

### H28 javobi
**(a)** w²: 3 × 2, w³: 2 × 3 (qator — keyingi qatlam, ustun — oldingi qatlam). w³₁₃ — 2-qatlamdagi (yashirin) **3-neyrondan** 3-qatlamdagi (chiqish) **1-neyronga** og'irlik ("qayerga, qayerdan").

**(b)**
```
z² = w²·x + b² = [1·1 + 0·2 + 0,  0·1 − 1·2 + 1,  1·1 − 1·2 + 1] = [1, −1, 0]
a² = [0.731, 0.269, 0.5]
```
**(c)**
```
z³₁ = 1·0.731 + 1·0.269 − 2·0.5 + 0 = 0
z³₂ = −1·0.731 + 0·0.269 + 2·0.5 + 0 = 0.269
a³ = [0.5, 0.567]
```
**(d)**
```
Cₓ = ½·((1 − 0.5)² + (0 − 0.567)²) = ½·(0.25 + 0.321) = ½·0.571 = 0.286
```
**(e)** 2-chiqishda: kerakli javob 0, tarmoq 0.567 dedi (xato 0.567). 1-chiqishda xato 0.5. Ikkalasida ham tarmoq hali "ikkilanyapti": chiqishlar 0.5 atrofida.

### H29 javobi
**(a)** ∇C = (2v₁, 6v₂)

**(b)** η = 0.1, boshlanishda C = 4 + 3 = 7:
```
1-qadam: ∇C = (4, 6)       v = (2, 1) − 0.1·(4, 6)         = (1.6, 0.4)
                           C = 2.56 + 0.48                 = 3.04
2-qadam: ∇C = (3.2, 2.4)   v = (1.6, 0.4) − 0.1·(3.2, 2.4) = (1.28, 0.16)
                           C = 1.638 + 0.077               = 1.715
```
**(c)** η = 0.4:
```
1-qadam: ∇C = (4, 6)        v = (2 − 1.6, 1 − 2.4)        = (0.4, −1.4)
                            C = 0.16 + 5.88               = 6.04
2-qadam: ∇C = (0.8, −8.4)   v = (0.4 − 0.32, −1.4 + 3.36) = (0.08, 1.96)
                            C = 0.006 + 11.52             = 11.53
```
v₁ yo'nalishida yaxshi yaqinlashdi (2 → 0.4 → 0.08), lekin v₂ ishorasini almashtirib, kattalashib bormoqda (1 → −1.4 → 1.96). Bu **zigzag**: minimumdan o'tib ketish. C 7 → 6.04 → 11.53, ya'ni jarayon uzoqlashmoqda.

**(d)** v₂ yangilanishi: v₂' = v₂ − η·6v₂ = (1 − 6η)·v₂. Yaqinlashish uchun |1 − 6η| < 1 → **0 < η < 1/3**. η = 0.4 da 1 − 2.4 = −1.4: har qadamda ishora almashadi va 1.4 marta kattalashadi. Qiyalik qancha tik bo'lsa (bu yerda 3v₂²), shuncha kichik η kerak.

### H30 javobi
**(a)**
```
w²: 30 × 784    b²: 30 × 1    w³: 10 × 30    b³: 10 × 1
Parametrlar: 23 520 + 30 + 300 + 10 = 23 860
```
**(b)** Rasm 28 × 28 = 784 piksel, har bir piksel bitta kirish. Chiqishdagi 10 ta neyron 0–9 raqamlariga mos keladi.

**(c)** y(x) = (0, 0, 0, 0, 0, 0, 0, 1, 0, 0)ᵀ: 8-o'rindagi (indeks 7) element 1, qolganlari 0.

**(d)**
```
σ'(0)  = 0.5·0.5     = 0.25
σ'(2)  = 0.881·0.119 = 0.105
σ'(−2) = 0.119·0.881 = 0.105       (σ(−2) = 1 − 0.881 = 0.119)
```
z = 0 da neyron eng tez o'rganadi: gradient σ'(z) ga proporsional. |z| katta bo'lsa neyron "to'yingan", gradient kichik.

**(e)** Step funksiyada og'irlikni ozgina o'zgartirsak, chiqish yo umuman o'zgarmaydi, yo 0 dan 1 ga sakraydi. Hosilasi deyarli hamma joyda 0, shuning uchun gradient descent "qaysi tomonga siljish kerak"ligini bilmaydi. Sigmoid silliq: kichik o'zgarish chiqishni ham ozgina o'zgartiradi.

### H31 javobi
| | Javob | Izoh |
|---|---|---|
| a | **T** | ∂C/∂b = −2·Σrᵢ = 0 (H26(d)). |
| b | **F** | Kvadratlari yig'indisini minimallashtiradi, shuning uchun nomi "eng kichik kvadratlar". |
| c | **T** | ΔC ≈ −η·‖∇C‖² ≤ 0. Lekin bu yaqinlashish faqat kichik η uchun to'g'ri. |
| d | **F** | η juda katta bo'lsa minimumdan o'tib ketadi va uzoqlashishi mumkin (H27(d), H29(c)). |
| e | **F** | Teskari: wˡⱼₖ — (l−1)-qatlamdagi k-neyrondan l-qatlamdagi j-neyronga ("qayerga, qayerdan"). |
| f | **T** | Shuning uchun zˡ = wˡ·aˡ⁻¹ + bˡ oddiy matritsa ko'paytmasi bo'ladi. |
| g | **T** | Masalan σ(−1) = 0.269 = 1 − 0.731. |
| h | **F** | Maksimum z = 0 da, lekin qiymati 0.5·0.5 = **0.25**. |
| i | **F** | Sigmoid chiqishi hech qachon aynan 0 yoki 1 bo'lmaydi, shuning uchun C > 0. "To'g'ri sinf" tanlansa ham, C faqat 0 ga yaqinlashadi. |
| j | **F** | Training va test rasmlarni turli 250 kishidan iborat guruhlar yozgan. Model yangi qo'lyozmada tekshiriladi. |

<div style="page-break-before: always"></div>

### Variant F: vizual sharh

![H26 qoldiqlar](figures/f38_vF_residuals.svg)

**Qanday o'qiladi.** Chapda ma'lumot, least squares chizig'i (ko'k) va boshqa chiziq y = x + 1.5 (uzuq). O'ngda har bir nuqta uchun ikkala chiziqning qoldiqlari.

**Shakl va natija.**
- Ko'k ustunlarning musbat va manfiy qismlari **muvozanatlashgan**: Σr = 0. Bu bias'li modelda har doim shunday bo'ladi (∂C/∂b = 0 shartidan).
- Kulrang ustunlarda musbatlar ko'p (Σr = 0.5): chiziq nuqtalardan biroz pastda yotibdi, uni yuqoriga surish C ni kamaytiradi.
- Ikkala chiziq ko'zga yaqin ko'rinadi, lekin C (kvadratlar yig'indisi) 1.10 va 1.25. Least squares chizig'idan yaxshiroq chiziq yo'q.
- Qoldiqlarda **naqsh** bo'lmasligi kerak. Agar ular, masalan, avval musbat, keyin manfiy, keyin yana musbat bo'lsa, ma'lumot egri chiziqqa yaqinroq va chiziqli model yetarli emas.

**Imtihon uchun.** Javobni tekshirishning eng tez yo'li: qoldiqlar yig'indisi 0 ga teng bo'lishi kerak.

![H27 gradient descent](figures/f39_vF_gd_ls.svg)

**Qanday o'qiladi.** Chapda C(a, b) ning sath chiziqlari (bir xil C qiymatli nuqtalar), minimum yulduzcha bilan belgilangan. Ko'k yo'l η = 0.02 bilan, to'q sariq yo'l η = 0.1 bilan. O'ngda C qadamlar bo'yicha, logarifmik shkalada.

**Shakl va natija.**
- Sath chiziqlari **cho'zilgan ellips**. Ko'k yo'l avval tik tomonga tez tushadi (35 → 4.8 → 1.4), keyin ellipsning uzun o'qi bo'ylab sekin siljiydi. O'ngdagi ko'k chiziqning tik tushib, keyin yotiq davom etishi shundan.
- To'q sariq yo'l minimumdan o'tib, qarama-qarshi tomonga sakraydi va har qadamda uzoqlashadi. O'ng grafikda C ning **o'sishi** — learning rate juda katta ekanining eng aniq belgisi.
- Cost qadamlar bo'yicha kamayib borsa, η to'g'ri tanlangan. Kamayib, keyin sekinlashsa — normal. Ko'tarilsa yoki tebransa — η ni kamaytirish kerak.

**Imtihon uchun.** Bitta qadamdan keyin yangi C ni hisoblang. U eskisidan katta chiqsa, javobingiz "learning rate juda katta, jarayon uzoqlashadi" bo'ladi.

![H29 learning rate](figures/f40_vF_lr.svg)

**Qanday o'qiladi.** C = v₁² + 3v₂² ning sath chiziqlari va (2, 1) dan boshlangan gradient descent yo'li. Har bir nuqta yonida o'sha qadamdagi C.

**Shakl va natija.**
- η = 0.1 da yo'l minimumga **bir tomondan** yaqinlashadi: C 7 → 3.04 → 1.715.
- η = 0.4 da v₂ har qadamda **ishorasini almashtiradi** (1 → −1.4 → 1.96) va moduli 1.4 marta oshadi: zigzag tobora kengayadi. v₁ esa baribir kamayadi. Bitta yo'nalishda yaqinlashish, boshqasida uzoqlashish mumkin.
- Tikroq yo'nalish (3v₂²) kichikroq η talab qiladi: v₂ uchun η < 1/3, v₁ uchun η < 1. Butun funksiya uchun eng qattiq shart amal qiladi.

**Imtihon uchun.** Har bir koordinata uchun yangilanish v' = (1 − η·k)·v ko'rinishida yoziladi. |1 − η·k| < 1 bo'lsa yaqinlashadi, 1 − η·k manfiy bo'lsa ishora almashadi.

<div style="page-break-before: always"></div>

### Variant G (K-means va Jaccard)

HW1 dagi tavsiya masalasi faqat user-based Jaccard'ni so'raydi. Bu variantda item-based usul ham bor. K-means bo'yicha: bir necha iteratsiyali to'liq hisob, MapReduce versiyasi, silhouette score va boshlang'ich markazlarning natijaga ta'siri.

### H32. K-means to'liq hisob [30 ball]
K = 2, Evklid masofasi. Boshlang'ich markazlar: c₁ = A, c₂ = B.
```
A(1, 1)   B(2, 1)   C(1, 3)   D(5, 4)   E(6, 5)   F(7, 4)   G(4, 3)
```
- (a) 1-iteratsiya: har bir nuqtaning c₁ va c₂ gacha masofasi va klasteri.
- (b) Yangi markazlarni toping.
- (c) Yana biriktiring va markazlarni yangilang. Algoritm qachon to'xtaydi?
- (d) Yakuniy klasterlar, markazlar va SSE (markazgacha masofa kvadratlari yig'indisi).
- (e) Nima uchun boshlang'ich markazlar yomon tanlangan, lekin natija baribir yaxshi chiqdi?

### H33. K-means MapReduce bilan [15 ball]
H32 ning 2-iteratsiyasi: markazlar c₁ = (1, 2), c₂ = (4.8, 3.4). M0 Mapper A, B, C, D ni, M1 Mapper E, F, G ni oladi.
- (a) Mapper'larga nima broadcast qilinadi? Nima uchun bu arzon?
- (b) M0 va M1 chiqishlari: `<markaz, (nuqta, d²)>`.
- (c) Reducer chiqishi: yangi markazlar va SSD.
- (d) Mapper'larda combine ishlatilsa, ular nimani chiqaradi? Reducer yangi markazni qanday topadi?

### H34. Boshlang'ich markazlar ta'siri [15 ball]
Bir o'lchamli nuqtalar: 1, 2, 6, 7, 8, 14. K = 2. Masofa |x − c|.
- (a) Boshlang'ich markazlar 1 va 14: yakuniy klasterlar va SSE.
- (b) Boshlang'ich markazlar 1 va 2: yakuniy klasterlar va SSE.
- (c) Boshlang'ich markazlar 6 va 14: yakuniy klasterlar va SSE.
- (d) Qaysi natija eng yaxshi? Amalda bu muammo qanday hal qilinadi?

### H35. Silhouette score [10 ball]
H32 ning yakuniy klasterlari uchun:
- (a) A nuqtaning silhouette qiymatini toping.
- (b) G nuqtaning silhouette qiymatini toping.
- (c) Natijalarni izohlang: qaysi nuqta yaxshi klasterlangan, qaysi biri chegarada?

### H36. User-based va item-based Jaccard [20 ball]
```
      M1  M2  M3  M4  M5  M6
U1     1   1   1   0   0   0
U2     0   1   1   1   1   0
U3     1   0   1   0   0   1
U4     0   0   0   1   1   1
U5     0   1   1   0   1   0
```
- (a) Har bir foydalanuvchini to'plam ko'rinishida yozing.
- (b) Jaccard(U5, Uᵢ) ni i = 1..4 uchun toping.
- (c) U5 ga eng o'xshash 2 ta foydalanuvchi orqali tavsiya ro'yxati.
- (d) Item-based: U5 ko'rmagan har bir film (M1, M4, M6) uchun U5 ko'rgan filmlar (M2, M3, M5) bilan Jaccard o'xshashligini toping. Qaysi film birinchi tavsiya qilinadi?
- (e) Nima uchun Jaccard ikkalasi ham ko'rmagan filmlarni (0–0) hisobga olmaydi?

### H37. True/False [10 ball]
- a. K-means natijasi boshlang'ich markazlarga bog'liq emas.
- b. K-means'da har iteratsiyada SSE kamayadi yoki o'zgarmaydi.
- c. K-means'da k ni algoritm o'zi aniqlaydi.
- d. Eng yaqin markazni topish uchun masofa kvadratlarini solishtirish yetarli.
- e. Silhouette qiymati manfiy bo'lsa, nuqta noto'g'ri klasterda bo'lishi ehtimoli katta.
- f. K-means MapReduce versiyasida nuqtalar Reducer'larga broadcast qilinadi.
- g. Jaccard(A, B) = Jaccard(B, A).
- h. Jaccard(A, B) = 1 bo'lsa, A va B to'plamlar bir xil.
- i. Item-based usulda foydalanuvchilar emas, filmlar orasidagi o'xshashlik hisoblanadi.
- j. Ikki foydalanuvchi bir nechta umumiy film ko'rgan bo'lsa ham, ularning Jaccard o'xshashligi 0 bo'lishi mumkin.

<div style="page-break-before: always"></div>

### Variant G javoblari

### H32 javobi
**Maslahat:** eng yaqin markazni topish uchun d² ni solishtirish yetarli (ildiz olish shart emas). Quyida ikkalasi ham ko'rsatilgan.

**(a)** c₁ = (1, 1), c₂ = (2, 1):
```
Nuqta    c₁ gacha d² (d)    c₂ gacha d² (d)    Klaster
A(1,1)    0  (0)             1  (1)             1
B(2,1)    1  (1)             0  (0)             2
C(1,3)    4  (2)             5  (2.24)          1
D(5,4)   25  (5)            18  (4.24)          2
E(6,5)   41  (6.40)         32  (5.66)          2
F(7,4)   45  (6.71)         34  (5.83)          2
G(4,3)   13  (3.61)          8  (2.83)          2
```
**(b)**
```
c₁ = ((1 + 1)/2, (1 + 3)/2)                         = (1, 2)
c₂ = ((2+5+6+7+4)/5, (1+4+5+4+3)/5) = (24/5, 17/5)  = (4.8, 3.4)
```
**(c) 2-iteratsiya** (c₁ = (1, 2), c₂ = (4.8, 3.4)):
```
Nuqta    c₁ gacha d² (d)    c₂ gacha d² (d)    Klaster
A(1,1)    1  (1)            20.2  (4.49)        1
B(2,1)    2  (1.41)         13.6  (3.69)        1   ← o'zgardi
C(1,3)    1  (1)            14.6  (3.82)        1
D(5,4)   20  (4.47)          0.4  (0.63)        2
E(6,5)   34  (5.83)          4.0  (2)           2
F(7,4)   40  (6.32)          5.2  (2.28)        2
G(4,3)   10  (3.16)          0.8  (0.89)        2

c₁ = ((1+2+1)/3, (1+1+3)/3) = (4/3, 5/3) ≈ (1.33, 1.67)
c₂ = ((5+6+7+4)/4, (4+5+4+3)/4) = (22/4, 16/4) = (5.5, 4)
```
**3-iteratsiya** (c₁ = (1.33, 1.67), c₂ = (5.5, 4)):
```
A: 0.56 | 29.25 → 1    B: 0.89 | 21.25 → 1    C: 1.89 | 21.25 → 1
D: 18.89 | 0.25 → 2    E: 32.89 | 1.25 → 2    F: 37.56 | 2.25 → 2
G: 8.89 | 3.25 → 2
```
Hech bir nuqta klasterini o'zgartirmadi → **STOP**.

**(d)**
```
Klaster 1 = {A, B, C},     markaz (4/3, 5/3)
Klaster 2 = {D, E, F, G},  markaz (5.5, 4)
SSE = (0.556 + 0.889 + 1.889) + (0.25 + 1.25 + 2.25 + 3.25) = 3.333 + 7 = 10.333
```
**(e)** Ikkala boshlang'ich markaz ham chap pastki guruhda edi, shuning uchun 1-iteratsiyada B noto'g'ri klasterga tushdi. Lekin c₂ ga ko'p nuqta yig'ilgani uchun u o'ng tomonga "tortildi" (4.8, 3.4), va 2-iteratsiyada B o'z joyiga qaytdi. Ma'lumotda ikki guruh aniq ajralgan bo'lsa, K-means ko'pincha o'zini tuzatadi. H34 da bu har doim ham shunday emasligi ko'rsatilgan.

### H33 javobi
**(a)** k = 2 ta markaz: c₁ = (1, 2), c₂ = (4.8, 3.4). Markazlar soni juda kichik (k ta son juftligi), nuqtalar esa millionlab bo'lishi mumkin. Shuning uchun nuqtalarni ko'chirmasdan markazlarni har bir Mapper'ga yuborish arzon.

**(b)**
```
M0: <c₁, ((1,1), 1)>,  <c₁, ((2,1), 2)>,  <c₁, ((1,3), 1)>,  <c₂, ((5,4), 0.4)>
M1: <c₂, ((6,5), 4.0)>,  <c₂, ((7,4), 5.2)>,  <c₂, ((4,3), 0.8)>
```
**(c)**
```
c₁: [(1,1), (2,1), (1,3)]          → yangi markaz (4/3, 5/3)
                                     Σd² = 1 + 2 + 1 = 4
c₂: [(5,4), (6,5), (7,4), (4,3)]   → yangi markaz (5.5, 4)
                                     Σd² = 0.4 + 4 + 5.2 + 0.8 = 10.4
<"SSD", 4 + 10.4 = 14.4>
```
SSD eski markazlarga nisbatan hisoblangan (14.4). Yangi markazlar bilan u 10.333 ga tushadi (H32(d)).

**(d)** Combine har bir markaz uchun (koordinatalar yig'indisi, nuqtalar soni, Σd²) ni chiqaradi. Bu o'rtacha qiymatni combine qilish usuli bilan bir xil (H23):
```
M0: <c₁, ((4, 5), 3, 4)>,     <c₂, ((5, 4), 1, 0.4)>
M1: <c₂, ((17, 12), 3, 10.0)>
Reducer c₂: ((5 + 17)/(1 + 3), (4 + 12)/(1 + 3)) = (22/4, 16/4) = (5.5, 4)
```

### H34 javobi
**(a)** Markazlar 1 va 14:
```
1, 2, 6, 7 → c=1 ga yaqinroq (7: |7−1| = 6 < |7−14| = 7);  8, 14 → c=14
Yangi markazlar: (1+2+6+7)/4 = 4,   (8+14)/2 = 11
Qayta: 6 → |6−4| = 2 < 5,  7 → 3 < 4,  8 → 4 > 3   → o'zgarish yo'q, STOP
Klasterlar {1, 2, 6, 7}, {8, 14}
SSE = (9 + 4 + 4 + 9) + (9 + 9) = 44
```
**(b)** Markazlar 1 va 2:
```
1 → c=1;  2, 6, 7, 8, 14 → c=2           Markazlar: 1,  (2+6+7+8+14)/5 = 7.4
Qayta: 2 → |2−1| = 1 < 5.4 → 1-klasterga
{1, 2}, {6, 7, 8, 14}                    Markazlar: 1.5,  35/4 = 8.75
Qayta: 6 → |6−1.5| = 4.5 > 2.75 → o'zgarish yo'q, STOP
SSE = (0.25 + 0.25) + (7.5625 + 3.0625 + 0.5625 + 27.5625) = 0.5 + 38.75 = 39.25
```
**(c)** Markazlar 6 va 14:
```
1, 2, 6, 7, 8 → c=6  (8: |8−6| = 2 < 6);  14 → c=14
Markazlar: (1+2+6+7+8)/5 = 4.8,  14.  Qayta: 8 → 3.2 < 6 → o'zgarish yo'q, STOP
Klasterlar {1, 2, 6, 7, 8}, {14}
SSE = (14.44 + 7.84 + 1.44 + 4.84 + 10.24) + 0 = 38.8
```
**(d)** Eng kichik SSE — **(c), 38.8**. Uchta start uchta har xil natija berdi, (a) va (b) esa mahalliy (lokal) minimumda to'xtab qoldi. Amalda K-means turli boshlang'ich markazlar bilan bir necha marta ishga tushiriladi va SSE eng kichik natija tanlanadi.

### H35 javobi
**(a)** A(1, 1), o'z klasteri {B, C}, boshqa klaster {D, E, F, G}:
```
i = (d(A,B) + d(A,C))/2 = (1 + 2)/2 = 1.5
n = (d(A,D) + d(A,E) + d(A,F) + d(A,G))/4 = (5 + 6.403 + 6.708 + 3.606)/4 = 5.429
s = (5.429 − 1.5)/5.429 = 0.724
```
**(b)** G(4, 3), o'z klasteri {D, E, F}, boshqa klaster {A, B, C}:
```
i = (√2 + √8 + √10)/3 = (1.414 + 2.828 + 3.162)/3 = 2.468
n = (√13 + √8 + 3)/3  = (3.606 + 2.828 + 3)/3     = 3.145
s = (3.145 − 2.468)/3.145 = 0.215
```
**(c)** A yaxshi klasterlangan (0.724): o'z guruhiga yaqin, boshqasidan uzoq. G chegaraga yaqin (0.215): u ikki guruh orasida joylashgan, o'z klasteridagi nuqtalargacha o'rtacha masofa boshqa klasternikidan unchalik kichik emas. Qiymat musbat, shuning uchun G noto'g'ri klasterda emas.

### H36 javobi
**(a)**
```
U1 = {M1, M2, M3}          U4 = {M4, M5, M6}
U2 = {M2, M3, M4, M5}      U5 = {M2, M3, M5}
U3 = {M1, M3, M6}
```
**(b)**
```
J(U5, U1) = |{M2,M3}|    / |{M1,M2,M3,M5}|        = 2/4 = 0.50
J(U5, U2) = |{M2,M3,M5}| / |{M2,M3,M4,M5}|        = 3/4 = 0.75
J(U5, U3) = |{M3}|       / |{M1,M2,M3,M5,M6}|     = 1/5 = 0.20
J(U5, U4) = |{M5}|       / |{M2,M3,M4,M5,M6}|     = 1/5 = 0.20
```
**(c)** Eng o'xshash 2 kishi: U2 (0.75), U1 (0.50). U2 → M4, U1 → M1. Tavsiya: **{M1, M4}** (U2 o'xshashroq, shuning uchun M4 birinchi).

**(d)** Ustunlar (filmni kim ko'rgan):
```
M1 = {U1, U3}   M2 = {U1, U2, U5}   M3 = {U1, U2, U3, U5}
M4 = {U2, U4}   M5 = {U2, U4, U5}   M6 = {U3, U4}

          M2            M3            M5            Eng kattasi
M1    1/4 = 0.25    2/4 = 0.50    0/5 = 0       0.50 (M3)
M4    1/4 = 0.25    1/5 = 0.20    2/3 = 0.667   0.667 (M5)
M6    0/5 = 0       1/5 = 0.20    1/4 = 0.25    0.25 (M5)
```
Birinchi **M4** (M5 ga juda o'xshash: M5 ni ko'rganlarning 2 tasi M4 ni ham ko'rgan), keyin M1, keyin M6. Ikkala usul ham bir xil 2 ta filmni tanladi.

**(e)** Har bir foydalanuvchi filmlarning juda kichik qismini ko'radi, shuning uchun "ikkalasi ham ko'rmagan" filmlar juda ko'p. Ularni o'xshashlik sifatida hisoblasak, deyarli hamma juftlik o'xshash bo'lib chiqadi. Ikkala odamning ham bir filmni ko'rmagani ular haqida hech narsa demaydi.

### H37 javobi
| | Javob | Izoh |
|---|---|---|
| a | **F** | H34 da uchta start uch xil natija berdi. |
| b | **T** | Biriktirish ham, markazni o'rtachaga ko'chirish ham SSE ni oshirmaydi. Shuning uchun algoritm albatta to'xtaydi (lekin lokal minimumda bo'lishi mumkin). |
| c | **F** | k oldindan beriladi. Uni tanlash uchun turli k da silhouette yoki SSE solishtiriladi. |
| d | **T** | √ o'suvchi funksiya, tartib o'zgarmaydi (H32 dagi maslahat). |
| e | **T** | s < 0 → boshqa klasterdagi nuqtalar o'zinikidan yaqinroq. |
| f | **F** | **Markazlar** Mapper'larga broadcast qilinadi, nuqtalar joyida qoladi. |
| g | **T** | Kesishma va birlashma simmetrik. |
| h | **T** | \|A∩B\| = \|A∪B\| faqat A = B bo'lganda. |
| i | **T** | Ustunlar (filmni kim ko'rgan) solishtiriladi (H36(d)). |
| j | **F** | Umumiy film bo'lsa, kesishma ≥ 1, demak Jaccard > 0. |

<div style="page-break-before: always"></div>

### Variant G: vizual sharh

![H32 K-means](figures/f41_vG_kmeans.svg)

**Qanday o'qiladi.** Uchta panel uchta iteratsiya. Nuqta rangi uning klasterini, X belgisi esa markazni ko'rsatadi.

**Shakl va natija.**
- 1-panelda ikkala markaz chap pastda, bir-biriga juda yaqin. Shuning uchun o'ngdagi to'rtta nuqta va B ham to'q sariq klasterga tushadi.
- 2-panelda to'q sariq markaz o'z nuqtalarining o'rtasiga "tortildi" (4.8, 3.4). B endi ko'k markazga yaqinroq va klasterini almashtiradi.
- 3-panelda hech bir nuqta rangini o'zgartirmadi. Bu to'xtash sharti: **ranglar o'zgarmasa, algoritm tugadi**.
- Markazlar har doim o'z nuqtalarining o'rtasida bo'ladi. Markaz o'z nuqtalaridan uzoqda tursa, hisobda xato bor.

**Imtihon uchun.** Har bir iteratsiyada jadval tuzing: nuqta, ikkala markazgacha d² va klaster. Klaster ustuni oldingi iteratsiya bilan bir xil bo'lsa, to'xtang.

![H34 boshlang'ich markazlar](figures/f42_vG_init.svg)

**Qanday o'qiladi.** Chapda bir xil 6 ta nuqta uchta har xil start bilan klasterlangan. Vertikal chiziqchalar yakuniy markazlar. O'ngda har bir natijaning SSE si.

**Shakl va natija.**
- Uchala qatorda nuqtalar har xil bo'lingan. K-means **lokal** minimumda to'xtaydi, natija boshlang'ich markazlarga bog'liq.
- Eng yaxshi bo'linish (c) da 14 alohida qolgan. Bu nuqta boshqalardan juda uzoq (outlier), uni alohida klasterga ajratish SSE ni eng ko'p kamaytiradi.
- SSE kichik bo'lsa, klasterlar zichroq. Turli startlarni SSE bo'yicha solishtirish mumkin, lekin turli K larni solishtirib bo'lmaydi: K oshsa, SSE doim kamayadi.

**Imtihon uchun.** "Qaysi natija yaxshi?" degan savolga SSE bilan javob bering. "Amalda nima qilinadi?" degan savolga: bir necha marta turli start bilan ishga tushirib, eng kichik SSE li natijani tanlash.

![H36 Jaccard](figures/f43_vG_jaccard.svg)

**Qanday o'qiladi.** Chapda foydalanuvchilar orasidagi Jaccard o'xshashligi: katak qanchalik to'q bo'lsa, o'xshashlik shunchalik katta. Diagonal har doim 1. To'q sariq ramka U5 qatori. O'ngda U5 ko'rmagan filmlar (qatorlar) va ko'rgan filmlar (ustunlar) orasidagi o'xshashlik.

**Shakl va natija.**
- Matritsa diagonalga nisbatan **simmetrik**: J(A, B) = J(B, A). Faqat bir yarmini hisoblash kifoya.
- U5 qatoridagi eng to'q katak U2 (0.75). U2 ko'rgan, lekin U5 ko'rmagan film (M4) birinchi tavsiya bo'ladi.
- O'ngda har bir qatordagi eng to'q katak shu filmning "eng yaqin qo'shnisi". Qator maksimumi qanchalik katta bo'lsa, film shunchalik yuqorida tavsiya qilinadi: M4 (0.67) → M1 (0.50) → M6 (0.25).
- Oq katak (0) ikki odam bitta ham umumiy film ko'rmaganini bildiradi (U1 va U4). Ular bir-biri uchun tavsiya manbai bo'la olmaydi.

**Imtihon uchun.** Jaccard = kesishma / birlashma. Maxrajni topishda ikkala to'plamdagi elementlarni ikki marta sanab yubormang.

<div style="page-break-before: always"></div>

### Variant H (Data Mining turlari va klassifikatsiya)

Bu variant 6, 8 va 10-bo'limlarni qamraydi. Unda real vaziyatga mos data mining funksiyasini tanlash, qoidaga asoslangan modelni test qilish, confusion matrix'ni noldan tuzish, barcha metrikalar (specificity va F1 ham) va baholash usullari bo'yicha masalalar bor.

### H38. Qaysi data mining funksiyasi? [15 ball]
Har bir vaziyat uchun funksiyani tanlang: **assotsiatsiya, klassifikatsiya, numeric prediction, klasterlash, outlier tahlili, graf tahlili**. Supervised yoki unsupervised ekanini ham yozing.
1. Supermarket qaysi mahsulotlar birga sotib olinishini bilmoqchi.
2. Bank o'tmishdagi "qaytargan / qaytarmagan" yorliqli kreditlar asosida yangi arizachini baholamoqchi.
3. Telekom kompaniyasi mijozlarni oldindan belgilangan guruhlarsiz segmentlarga bo'lmoqchi.
4. Kartadan tunda chet elda odatdagidan 50 barobar katta to'lov qilindi.
5. Ko'chmas mulk sayti uyning narxini bashorat qilmoqchi.
6. Ijtimoiy tarmoqda eng ta'sirli foydalanuvchilarni topish kerak.
7. Pochta xizmati xat spam yoki spam emasligini aniqlamoqchi.
8. Zavod sensori odatdan tashqari haroratni aniqlashi kerak.
9. Yangiliklar sayti maqolalarni oldindan belgilanmagan mavzular bo'yicha guruhlamoqchi.
10. Onlayn do'kon "bu mahsulotni olganlar yana nimani olgan?" blokini qo'shmoqchi.

Qo'shimcha savol: statistika muzqaymoq sotuvi oshgan oylarda suvga cho'kish holatlari ham oshganini ko'rsatdi. "Muzqaymoq cho'kishga sabab bo'ladi" degan xulosa to'g'rimi?

### H39. Qoidaga asoslangan model [15 ball]
Model: `IF income = 'high' OR (age > 40 AND house = 'yes') THEN loan = 'approve' ELSE 'reject'`
```
ID   income   age   house   haqiqiy
P1   high     35    no      approve
P2   low      45    yes     approve
P3   medium   50    no      reject
P4   high     28    no      reject
P5   medium   42    yes     approve
P6   low      30    yes     reject
P7   medium   38    yes     approve
P8   low      41    no      reject
```
- (a) Har bir yozuv uchun bashoratni yozing va to'g'ri/noto'g'ri belgilang.
- (b) Accuracy'ni toping.
- (c) "approve" ni musbat sinf deb olib, confusion matrix'ni tuzing.
- (d) Precision, recall, specificity.
- (e) Yangi arizachi: income = medium, age = 40, house = yes. Natija qanday?
- (f) Qoidani qanday o'zgartirsak, P7 to'g'ri bashorat qilinadi? Bu o'zgarish boshqa yozuvlarga ta'sir qiladimi?

### H40. Ikki modelni solishtirish [20 ball]
Tibbiy skrining: 1000 kishi, ulardan 100 tasi haqiqatan kasal.
```
Model A:  TP = 90,  FN = 10,  FP = 90,  TN = 810
Model B:  TP = 60,  FN = 40,  FP = 10,  TN = 890
```
- (a) Har bir model uchun accuracy, error rate, sensitivity, specificity, precision, F1.
- (b) Qaysi model accuracy bo'yicha yaxshiroq? F1 bo'yicha-chi?
- (c) Birinchi bosqich skrining uchun (shubhali bemorlar keyin qo'shimcha tekshiriladi) qaysi model to'g'ri tanlov? Nima uchun?
- (d) Qaysi holatda Model B afzal bo'ladi?

### H41. Confusion matrix'ni noldan tuzish [15 ball]
12 ta test yozuvi (Y = yes, N = no):
```
#          1  2  3  4  5  6  7  8  9  10 11 12
Haqiqiy    Y  N  Y  N  N  Y  N  Y  N  N  Y  N
Bashorat   Y  N  N  N  Y  Y  N  Y  N  N  N  Y
```
- (a) Har bir yozuvni TP, FN, FP yoki TN deb belgilang.
- (b) Confusion matrix (P, N, P', N' bilan).
- (c) Accuracy, error rate, sensitivity, specificity, precision, F1.

### H42. Baholash usullari [15 ball]
Ma'lumotda 1500 ta yozuv bor.
- (a) Holdout: training va test qismlarida nechtadan yozuv bo'ladi?
- (b) 10-fold cross-validation: har bir iteratsiyada test va training'da nechtadan yozuv? Jami nechta model quriladi? Bitta yozuv necha marta test'da va necha marta training'da qatnashadi?
- (c) 5-fold cross-validation aniqliklari: 0.82, 0.86, 0.80, 0.84, 0.88. Yakuniy baho qancha?
- (d) Holdout va random subsampling farqi nima?
- (e) Model aniqligini training set'ning o'zida o'lchasak nima bo'ladi?

### H43. True/False [10 ball]
- a. Klasterlash supervised learning usuli.
- b. Numeric prediction'da natija diskret sinf bo'ladi.
- c. Test set training set'dan mustaqil bo'lishi shart.
- d. k-fold cross-validation'da har bir yozuv test'da aynan bir marta qatnashadi.
- e. Error rate = 1 − accuracy.
- f. Precision = TP / P.
- g. Specificity = TN / N.
- h. Accuracy yuqori bo'lsa, model har doim foydali.
- i. Outlier har doim shovqin, uni tashlab yuborish kerak.
- j. Ikki o'zgaruvchi birga o'zgarsa (korrelyatsiya), biri ikkinchisining sababi bo'ladi.

<div style="page-break-before: always"></div>

### Variant H javoblari

### H38 javobi
| # | Funksiya | Turi | Izoh |
|---|---|---|---|
| 1 | Assotsiatsiya | unsupervised | Frequent pattern, Apriori (7-bo'lim). |
| 2 | Klassifikatsiya | supervised | Yorliqli o'tmish ma'lumoti, natija diskret (qaytaradi/yo'q). |
| 3 | Klasterlash | unsupervised | Guruhlar oldindan berilmagan (K-means). |
| 4 | Outlier tahlili | unsupervised | Odatiy xatti-harakatdan keskin farq qiladi. |
| 5 | Numeric prediction | supervised | Natija uzluksiz son (narx). Least squares shunga misol. |
| 6 | Graf tahlili | unsupervised | Foydalanuvchilar va bog'lanishlar graf hosil qiladi (PageRank). |
| 7 | Klassifikatsiya | supervised | Ikki sinf: spam / spam emas. |
| 8 | Outlier tahlili | unsupervised | Sensor ma'lumoti (data stream), g'ayrioddiy qiymat. |
| 9 | Klasterlash | unsupervised | Mavzular oldindan berilmagan. |
| 10 | Assotsiatsiya | unsupervised | "A ni olganlar B ni ham oladi" (X → Y qoidasi). |

Farqni eslab qolish: **yorliq (to'g'ri javob) bor bo'lsa** — supervised (klassifikatsiya yoki numeric prediction), **yo'q bo'lsa** — unsupervised. 7 bilan 9 ni solishtiring: ikkalasida ham matn sinflanadi, lekin 7 da sinflar oldindan ma'lum.

**Qo'shimcha savol:** yo'q. Ikkalasining ham sababi uchinchi omil: issiq havo. Yozda muzqaymoq ham ko'p sotiladi, odamlar ham ko'p cho'miladi. **Korrelyatsiya ≠ sabab.**

### H39 javobi
**(a)**
```
ID   income=high?   age>40 va house=yes?   bashorat   haqiqiy   natija
P1   ha             −                       approve    approve   ✓ TP
P2   yo'q           45>40, yes → ha         approve    approve   ✓ TP
P3   yo'q           50>40, lekin no → yo'q  reject     reject    ✓ TN
P4   ha             −                       approve    reject    ✗ FP
P5   yo'q           42>40, yes → ha         approve    approve   ✓ TP
P6   yo'q           30>40 emas → yo'q       reject     reject    ✓ TN
P7   yo'q           38>40 emas → yo'q       reject     approve   ✗ FN
P8   yo'q           41>40, lekin no → yo'q  reject     reject    ✓ TN
```
OR ning birinchi sharti bajarilsa, ikkinchisini tekshirish shart emas.

**(b)** Accuracy = 6/8 = **75%**

**(c)**
```
                    Bashorat: approve   Bashorat: reject
Haqiqiy approve     TP = 3              FN = 1             P = 4
Haqiqiy reject      FP = 1              TN = 3             N = 4
                    P' = 4              N' = 4             All = 8
```
**(d)**
```
Precision   = 3/4 = 75%       Recall = 3/4 = 75%       Specificity = 3/4 = 75%
```
**(e)** income = medium → birinchi shart yo'q. age = 40, lekin shart **age > 40** (qat'iy katta), 40 > 40 yolg'on. Natija: **reject**. Chegaraviy qiymatlarda > va ≥ ni diqqat bilan o'qing.

**(f)** Masalan, `age > 35` deb o'zgartirsak, P7 (38, yes) approve bo'ladi. Tekshiramiz: P6 (30) baribir reject, P3 va P8 da house = no, ularga ta'sir yo'q. Yangi accuracy 7/8 = 87.5%. Lekin qoidani **test set'ga qarab** moslash xato: shunda test set training'ga aylanadi va baho haddan tashqari optimistik chiqadi. Qoidani training set'da o'zgartirib, keyin **yangi** test set'da tekshirish kerak.

### H40 javobi
**(a)** Har ikkalasida P = 100, N = 900.
```
                 Model A                       Model B
Accuracy     (90+810)/1000 = 90%          (60+890)/1000 = 95%
Error rate   (90+10)/1000  = 10%          (10+40)/1000  = 5%
Sensitivity  90/100        = 90%          60/100        = 60%
Specificity  810/900       = 90%          890/900       = 98.9%
Precision    90/180        = 50%          60/70         = 85.7%
F1           2·0.5·0.9/1.4 = 0.643        2·0.857·0.6/1.457 = 0.706
```
**(b)** Accuracy bo'yicha ham, F1 bo'yicha ham **B** yaxshiroq.

**(c)** Skrining uchun **Model A**. U 100 ta kasaldan 90 tasini topadi, B esa faqat 60 tasini, ya'ni 40 ta kasal "sog'lom" deb uyiga ketadi (FN). A ning 90 ta FP si qo'shimcha tekshiruvda aniqlanadi, bu arzonroq. Bu yerda asosiy metrika — **sensitivity (recall)**.

**(d)** FP qimmat bo'lganda: masalan, ijobiy natijadan keyin og'ir va xavfli davolash boshlansa, yoki tasdiqlovchi (ikkinchi bosqich) test kerak bo'lsa. Unda yuqori precision va specificity muhim. Xulosa: "eng yaxshi model" metrikaga emas, **xatoning narxiga** bog'liq.

### H41 javobi
**(a)**
```
#     1   2   3   4   5   6   7   8   9   10  11  12
      TP  TN  FN  TN  FP  TP  TN  TP  TN  TN  FN  FP
```
**(b)**
```
                Bashorat: Y   Bashorat: N
Haqiqiy Y       TP = 3        FN = 2         P = 5
Haqiqiy N       FP = 2        TN = 5         N = 7
                P' = 5        N' = 7         All = 12
```
**(c)**
```
Accuracy    = (3 + 5)/12    = 66.7%
Error rate  = (2 + 2)/12    = 33.3%
Sensitivity = 3/5           = 60%
Specificity = 5/7           = 71.4%
Precision   = 3/(3 + 2)     = 60%
F1          = 2·0.6·0.6/(0.6 + 0.6) = 0.6
```
Precision va recall teng bo'lsa, F1 ham ularga teng bo'ladi.

### H42 javobi
**(a)** 2/3 va 1/3: training **1000**, test **500**.

**(b)** Har bir qism 1500/10 = 150 ta yozuv.
```
Har iteratsiyada: test 150, training 1350
Jami modellar: 10 ta
Bitta yozuv: test'da 1 marta, training'da 9 marta
```
**(c)** (0.82 + 0.86 + 0.80 + 0.84 + 0.88)/5 = 4.20/5 = **0.84** (84%)

**(d)** Holdout — bitta tasodifiy bo'linish, natija shu bo'linishga bog'liq bo'lib qolishi mumkin. Random subsampling — holdout k marta turli tasodifiy bo'linishlar bilan takrorlanadi va aniqliklar o'rtachasi olinadi, shuning uchun baho barqarorroq. Lekin unda ba'zi yozuvlar test'ga hech tushmasligi, boshqalari bir necha marta tushishi mumkin. k-fold'da esa har bir yozuv aynan bir marta test'da bo'ladi.

**(e)** Baho haddan tashqari optimistik bo'ladi: model training misollarni "yodlab olgan" bo'lishi mumkin (overfitting). Bu imtihon savollarini oldindan ko'rib, keyin o'sha savollar bilan bilimni tekshirishga o'xshaydi.

### H43 javobi
| | Javob | Izoh |
|---|---|---|
| a | **F** | Klasterlashda yorliq yo'q — unsupervised. |
| b | **F** | Numeric prediction'da natija uzluksiz son (narx, harorat). Diskret sinf — klassifikatsiya. |
| c | **T** | Aks holda aniqlik baholanmaydi, "yodlangan" javoblar tekshiriladi (H42(e)). |
| d | **T** | k ta qism, har biri bir marta test bo'ladi (H42(b)). |
| e | **T** | (FP + FN)/All = 1 − (TP + TN)/All. |
| f | **F** | TP/P — recall (sensitivity). Precision = TP/(TP + FP) = TP/P'. |
| g | **T** | Haqiqiy manfiylarning qanchasi to'g'ri topilgani. |
| h | **F** | Nomutanosib ma'lumotda hammasiga "no" degan model ham 99% accuracy olishi mumkin (H40 dagi B ham 40% kasalni o'tkazib yuboradi). |
| i | **F** | "Birovning axlati — boshqaning xazinasi": firibgarlikni aniqlashda outlier eng qimmatli ma'lumot (H38, 4). |
| j | **F** | Korrelyatsiya ≠ sabab (H38, muzqaymoq misoli). |

<div style="page-break-before: always"></div>

### Variant H: vizual sharh

![H40 metrikalar](figures/f44_vH_metrics.svg)

**Qanday o'qiladi.** Har bir metrika uchun ikkita ustun: ko'k Model A, to'q sariq Model B.

**Shakl va natija.**
- Ko'k ustunlar **tekis** (accuracy, sensitivity, specificity hammasi 0.9): A ikkala sinfni bir xil yaxshi ajratadi, lekin FP ko'p bo'lgani uchun precision past (0.5).
- To'q sariq ustunlar **notekis**: specificity va precision yuqori, sensitivity past (0.6). B "kasal" deyishdan qochadi: aytsa to'g'ri aytadi, lekin ko'p kasalni o'tkazib yuboradi.
- Accuracy va F1 bo'yicha B yutadi, lekin sensitivity bo'yicha A ancha oldinda. Qaysi model yaxshi ekanini grafik emas, **xatoning narxi** hal qiladi.
- Bitta metrikada ustunlar orasidagi farq katta bo'lsa (sensitivity: 0.9 va 0.6), modellar asosan shu jihatda farqlanadi.

**Imtihon uchun.** "Qaysi model yaxshi?" degan savolda avval vaziyatni aniqlang: FN qimmat bo'lsa (kasallik, firibgarlik) recall/sensitivity ni, FP qimmat bo'lsa (spam, og'ir davolash) precision/specificity ni tanlang.

![H42 cross-validation](figures/f45_vH_kfold.svg)

**Qanday o'qiladi.** Chapda 10-fold cross-validation: har bir qator bitta iteratsiya, to'q sariq katak test qismi, havorang kataklar training. O'ngda 5-fold aniqliklari va ularning o'rtachasi.

**Shakl va natija.**
- To'q sariq kataklar **diagonal** bo'ylab joylashgan: har bir qism aynan bir marta test bo'ladi va 9 marta training'da qatnashadi.
- O'ngda aniqliklar 0.80 dan 0.88 gacha tarqalgan. Tarqoqlik kichik bo'lsa, model barqaror. Katta bo'lsa (masalan, 0.6 va 0.95), natija ma'lumot qanday bo'linganiga kuchli bog'liq.
- Yakuniy baho — o'rtacha (0.84). Bitta holdout bo'linish 0.80 yoki 0.88 berishi mumkin edi. Cross-validation shuning uchun ishonchliroq.

**Imtihon uchun.** k-fold da: test = n/k, training = n − n/k, modellar soni = k, har bir yozuv 1 marta test'da va k − 1 marta training'da.

<div style="page-break-before: always"></div>

### Variant I (Hadoop va Cloud Computing)

Bu variant 1 va 3-bo'limlarni qamraydi: HDFS bloklari va nusxalari, DataNode buzilishi, Partitioner, data locality, nosozliklar, Google/Hadoop steki va Big Data'ning real misollari. Bu mavzular odatda imtihonda qisqa hisob yoki izoh savollari sifatida beriladi.

### H44. HDFS bloklari [15 ball]
Blok hajmi 128 MB, replication factor 3, 1 GB = 1024 MB.
- (a) 600 MB fayl: bloklar soni, oxirgi blok hajmi, nusxalar soni, diskda egallagan joy.
- (b) 2.5 GB fayl uchun xuddi shu savollar.
- (c) 50 MB fayl uchun xuddi shu savollar.
- (d) Klaster: 10 ta DataNode, har birida 2 TB disk. Unga nechta 1 GB lik fayl sig'adi?
- (e) 1000 ta 1 MB lik fayl va bitta 1000 MB lik fayl: har birida nechta blok? HDFS uchun qaysi biri qulayroq va nima uchun?

### H45. DataNode buzilishi [15 ball]
F fayl 4 ta blokdan iborat, replication 3. Bloklar 5 ta DataNode'ga quyidagicha joylashgan:
```
B1: DN1, DN2, DN4        B3: DN1, DN3, DN4
B2: DN2, DN3, DN5        B4: DN3, DN4, DN5
```
- (a) Har bir DataNode'da nechta blok nusxasi bor? Jami nechta?
- (b) DN3 buzildi. Qaysi bloklar nusxasini yo'qotdi? F faylni o'qish mumkinmi?
- (c) Shundan keyin NameNode nima qiladi? Har bir zarar ko'rgan blok uchun yangi nusxani qaysi tugunlarga qo'yish mumkin?
- (d) DN3 va DN5 bir vaqtda buzilsa-chi?
- (e) DN3, DN4, DN5 bir vaqtda buzilsa-chi?
- (f) NameNode'ning o'zi buzilsa nima bo'ladi?

### H46. Partitioner [10 ball]
HashPartitioner: partition = hash(key) mod R. So'zlar, ularning hash qiymatlari va Map chiqargan (so'z, 1) juftliklari soni:
```
so'z     big   data   cloud   map   reduce   hadoop   spark
hash     14    22     9       31    40       25       18
soni     120   300    80      40    40       60       90
```
- (a) R = 3 bo'lsa, har bir so'z qaysi Reducer'ga boradi? Har bir Reducer'ga nechta juftlik keladi?
- (b) R = 4 bo'lsa-chi?
- (c) Reducer'lar sonini oshirish yuk muvozanatini yaxshiladimi? Nima uchun?
- (d) Nima uchun bir xil kalit doim bir xil Reducer'ga borishi shart?

### H47. Data locality va nosozliklar [20 ball]
1.5 GB fayl Word Count bilan qayta ishlanadi (blok 128 MB). Map kodi (`.jar`) 50 KB.
- (a) Nechta Map vazifasi bo'ladi?
- (b) B5 blokining nusxalari DN2, DN4, DN7 da. JobTracker B5 uchun Map vazifasini qayerga qo'yishga harakat qiladi? Ular band bo'lsa-chi?
- (c) Barcha Map vazifalari "ma'lumotga kod" emas, "kodga ma'lumot" tamoyili bilan ishlasa, tarmoq orqali taxminan qancha ma'lumot ko'chadi? Data locality bilan-chi?
- (d) Quyidagi holatlarda Hadoop nima qiladi?
  1. Bitta Map vazifasi xato bilan to'xtadi.
  2. 3 ta Map vazifasini tugatgan tugun buzildi, Reducer'lar hali natijani olmagan.
  3. Bitta Map vazifasi boshqalardan 5 barobar sekin ishlayapti.
  4. Reducer buzildi.

### H48. Cloud Computing va Big Data [20 ball]
- (a) Har bir muammoni Google yechimi bilan juftlang: **transparency, fault tolerance, scalability** ↔ *GFS nusxalash va vazifani qayta ishga tushirish, yangi arzon PC qo'shish, MapReduce (dasturchi faqat Map va Reduce yozadi)*.
- (b) Google stekining har bir qismiga Hadoop'dagi mos qismni yozing: GFS, BigTable, MapReduce.
- (c) Qo'ng'iroq yozuvi: `"S_time": "20201010235540", "E_time": "20201011000215"`. Qo'ng'iroq qancha davom etgan?
- (d) Tungi avtobus marshruti uchun 5 ta hudud ma'lumoti:
```
Hudud                   R1      R2      R3      R4      R5
Tunda turgan odamlar    12000   8000    15000   5000    20000
Shu yerda yashovchilar  9000    8500    6000    1000    18000
```
Marshrut uchun eng muhim 2 ta hududni tanlang. Nima uchun R5 tanlanmaydi, garchi u yerda tunda eng ko'p odam bo'lsa ham?
- (e) Nima uchun Google qimmat super-server o'rniga minglab arzon kompyuter ishlatgan?

### H49. True/False [10 ball]
- a. HDFS'da faylning o'rtasini o'zgartirish mumkin.
- b. NameNode fayl ma'lumotlarining o'zini saqlaydi.
- c. 1 GB fayl replication 3 bilan diskda 3 GB joy egallaydi.
- d. 130 MB fayl 2 ta blokka bo'linadi va ikkinchi blok diskda 128 MB joy egallaydi.
- e. Data locality'da ma'lumot kod turgan tugunga ko'chiriladi.
- f. Speculative execution — sekin vazifani boshqa tugunda ham parallel ishga tushirish.
- g. HashPartitioner bir xil kalitni har doim bir xil Reducer'ga yuboradi.
- h. Hive — Facebook yaratgan, SQL'ga o'xshash so'rov tili.
- i. Scalability muammosini Google qimmatroq server sotib olib hal qilgan.
- j. Reducer buzilsa, barcha Map vazifalari qayta bajarilishi shart.

<div style="page-break-before: always"></div>

### Variant I javoblari

### H44 javobi
```
            Bloklar              Oxirgi blok        Nusxalar    Diskda
(a) 600 MB  600/128=4.69 → 5     600 − 4·128 = 88   5·3 = 15    600·3 = 1800 MB
(b) 2.5 GB  2560/128 = 20        128 (to'liq)       20·3 = 60   2.5·3 = 7.5 GB
(c) 50 MB   1                    50                 3           50·3 = 150 MB
```
Bloklar soni har doim yuqoriga yaxlitlanadi. Oxirgi (to'liq bo'lmagan) blok diskda faqat o'z hajmicha joy egallaydi, 128 MB emas.

**(d)**
```
Jami disk:      10 × 2 TB = 20 TB = 20 × 1024 GB = 20 480 GB
Bitta 1 GB fayl: 3 nusxa → 3 GB
Fayllar soni:   20 480 / 3 = 6826.7 → 6826 ta
```
Ya'ni foydalanish mumkin bo'lgan hajm xom hajmning taxminan 1/3 qismi (~6.67 TB). Bu ishonchlilik uchun to'lanadigan narx.

**(e)** 1000 ta kichik fayl → **1000 ta blok** (har bir fayl kamida bitta blok). Bitta 1000 MB fayl → **8 ta blok**. HDFS katta fayllar uchun mo'ljallangan. NameNode har bir fayl va blok haqidagi metadata'ni saqlaydi, shuning uchun 1000 ta yozuv 8 tadan ancha og'ir. Bundan tashqari, odatda har bir blok uchun alohida Map vazifasi ishga tushadi: 1000 ta mayda vazifa 8 ta katta vazifadan sekinroq ishlaydi.

### H45 javobi
**(a)**
```
DN1: B1, B3       → 2        DN4: B1, B3, B4   → 3
DN2: B1, B2       → 2        DN5: B2, B4       → 2
DN3: B2, B3, B4   → 3        Jami: 12 = 4 blok × 3 nusxa ✓
```
**(b)** DN3 da B2, B3, B4 bor edi. Ularning har birida 2 tadan nusxa qoldi:
```
B1: DN1, DN2, DN4  (zarar yo'q)     B3: DN1, DN4
B2: DN2, DN5                         B4: DN4, DN5
```
Har bir blokning kamida bitta nusxasi bor, shuning uchun **F faylni o'qish mumkin**.

**(c)** NameNode DataNode'lardan "tirikman" signali kelmayotganini sezadi va har bir blokning nusxalar soni 3 dan kam ekanini aniqlaydi. Keyin qolgan nusxadan yangi nusxa ko'chiriladi, buning uchun shu blokni saqlamagan tirik tugun tanlanadi:
```
B2 (DN2, DN5 da) → DN1 yoki DN4
B3 (DN1, DN4 da) → DN2 yoki DN5
B4 (DN4, DN5 da) → DN1 yoki DN2
```
Bitta blokning ikki nusxasi bitta tugunda turishi ma'nosiz: o'sha tugun buzilsa, ikkalasi ham yo'qoladi.

**(d)** DN3 + DN5: B2 faqat DN2 da, B4 faqat DN4 da qoladi. Har bir blokning kamida bitta nusxasi bor, shuning uchun fayl **hali o'qiladi**. Lekin bu xavfli holat: NameNode B2 va B4 ni birinchi navbatda nusxalashi kerak.

**(e)** DN3 + DN4 + DN5: B4 ning uchala nusxasi (DN3, DN4, DN5) yo'qoldi. B4 ni tiklab bo'lmaydi, shuning uchun **F faylni to'liq o'qib bo'lmaydi**. Shu sababli nusxalar odatda turli rack'larga joylashtiriladi: bitta rack'ning elektri o'chsa ham, boshqasida nusxa qoladi.

**(f)** Bloklarning o'zi DataNode'larda saqlanib qoladi, lekin ular qayerda ekanini (metadata) faqat NameNode biladi. NameNode'siz qaysi fayl qaysi bloklardan iboratligini bilib bo'lmaydi, ya'ni tizim ishlamay qoladi. Shuning uchun zaxira NameNode ishlatiladi.

### H46 javobi
**(a) R = 3**
```
big    14 mod 3 = 2     map     31 mod 3 = 1     spark  18 mod 3 = 0
data   22 mod 3 = 1     reduce  40 mod 3 = 1
cloud   9 mod 3 = 0     hadoop  25 mod 3 = 1

R0: cloud, spark                 → 80 + 90             = 170 juftlik
R1: data, map, reduce, hadoop    → 300 + 40 + 40 + 60  = 440 juftlik
R2: big                          → 120 juftlik
```
**(b) R = 4**
```
big 14 mod 4 = 2,  data 22 mod 4 = 2,  cloud 9 mod 4 = 1,  map 31 mod 4 = 3,
reduce 40 mod 4 = 0,  hadoop 25 mod 4 = 1,  spark 18 mod 4 = 2

R0: reduce               →  40
R1: cloud, hadoop        → 140
R2: big, data, spark     → 510
R3: map                  →  40
```
**(c)** Yo'q, aksincha yomonlashdi: eng ko'p yuklangan Reducer 440 dan 510 ga oshdi. Ish eng sekin Reducer tugaguncha tugamaydi. Hash kalitlarni taxminan teng taqsimlaydi, lekin kalitlar soni bo'yicha, juftliklar soni bo'yicha emas. "data" juda ko'p uchraydi (300), u qaysi Reducer'ga tushsa, o'sha Reducer og'ir bo'ladi. Bunday holatda Combine yordam beradi: Mapper'lar 300 ta (data, 1) o'rniga har biri bitta (data, n) yuboradi.

**(d)** Reducer kalitning yakuniy natijasini hisoblaydi (masalan, "data" ning jami soni). Agar "data" ning bir qismi R1 ga, bir qismi R2 ga borsa, ikkita qisman natija chiqadi va to'g'ri javob hech qayerda bo'lmaydi.

### H47 javobi
**(a)** 1.5 GB = 1536 MB, 1536/128 = **12** ta blok → odatda **12** ta Map vazifasi (har bir blokka bittadan).

**(b)** Avval B5 nusxasi turgan tugunlardan biriga: **DN2, DN4 yoki DN7** (ma'lumot lokal diskdan o'qiladi). Ular band bo'lsa, shu tugunlar bilan **bir rack'dagi** tugunga: rack ichidagi tarmoq tezroq va arzonroq. Bu ham bo'lmasa, istalgan bo'sh tugunga.

**(c)**
```
Data locality'siz: har bir Map o'z blokini tarmoq orqali oladi → 12 × 128 MB = 1536 MB
Data locality bilan: faqat kod yuboriladi                    → 12 × 50 KB  = 600 KB
```
Farq ~2600 barobar. Shuning uchun "kodni ma'lumotga olib boriladi".

**(d)**
1. **Map xatosi:** vazifa boshqa tugunda (iloji bo'lsa, shu blok nusxasi bor tugunda) qayta ishga tushiriladi.
2. **Tugun buzildi:** uning Map natijalari o'sha tugunning **lokal diskida** edi va ular ham yo'qoldi. Shuning uchun 3 ta Map vazifasi boshqa tugunlarda qayta bajariladi (HDFS'dagi boshqa nusxalardan o'qib).
3. **Sekin vazifa:** **speculative execution**: xuddi shu vazifa boshqa tugunda ham ishga tushiriladi, qaysi biri birinchi tugatsa, o'sha natija olinadi.
4. **Reducer buzildi:** faqat Reducer qayta ishga tushiriladi. Map natijalari Mapper'larning lokal diskida saqlangani uchun Map'larni qayta bajarish shart emas.

### H48 javobi
**(a)**
```
Transparency    → MapReduce (dasturchi faqat Map va Reduce yozadi)
Fault tolerance → GFS ma'lumotni nusxalaydi, buzilgan vazifa qayta ishga tushadi
Scalability     → shunchaki yangi arzon PC qo'shiladi
```
**(b)** GFS → **HDFS**, BigTable → **HBase**, MapReduce → **Hadoop MapReduce**. Ustiga Hive (SQL) va Pig qo'shiladi.

**(c)** Boshlanish 2020-10-10 23:55:40, tugash 2020-10-11 00:02:15. Qo'ng'iroq yarim tundan o'tgan, shuning uchun sanaga ham qarash kerak:
```
23:55:40 → 24:00:00 = 4 daqiqa 20 soniya
00:00:00 → 00:02:15 = 2 daqiqa 15 soniya
Jami: 6 daqiqa 35 soniya
```
Faqat soat qismini ayirsak (00:02:15 − 23:55:40), manfiy son chiqadi. Big Data'da bunday "chegaraviy holatlar" millionlab yozuvlar ichida albatta uchraydi.

**(d)**
```
Hudud     R1      R2      R3      R4      R5
Farq      3000    −500    9000    4000    2000
```
Tanlov: **R3 (9000)** va **R4 (4000)**. R5 da tunda 20 000 kishi bor, lekin ularning 18 000 tasi shu yerda yashaydi, ya'ni allaqachon uyida. Avtobus uyga qaytishi kerak bo'lgan odamlar uchun, shuning uchun hisobga mutlaq son emas, **farq** olinadi. R2 da farq manfiy: tunda bu hudud yashovchilarining bir qismi ham boshqa joyda.

**(e)** Kuchli server ma'lum chegaragacha kengayadi va juda qimmat: yetmay qolsa, undan ham qimmatrog'ini sotib olish kerak. Arzon PC'lar bilan esa shunchaki yangi kompyuter qo'shiladi (scalability). Arzon kompyuterlar tez-tez buziladi, lekin bu muammo dasturiy ta'minot bilan hal qilinadi: GFS nusxalash orqali, MapReduce vazifani qayta ishga tushirish orqali (fault tolerance).

### H49 javobi
| | Javob | Izoh |
|---|---|---|
| a | **F** | HDFS append-only: faqat oxiriga qo'shish mumkin. |
| b | **F** | NameNode faqat metadata (fayl nomlari, bloklar qayerda) saqlaydi. Ma'lumot DataNode'larda turadi. |
| c | **T** | Har bir blok 3 nusxada (H44). |
| d | **F** | 2 ta blok bo'ladi, lekin ikkinchisi faqat 2 MB joy egallaydi. |
| e | **F** | Teskari: kod ma'lumot turgan tugunga yuboriladi (H47(c)). |
| f | **T** | Qaysi biri birinchi tugatsa, o'sha natija olinadi. |
| g | **T** | hash(key) mod R kalitga bog'liq, shuning uchun natija har doim bir xil (H46(d)). |
| h | **T** | Pig — Yahoo, HBase — Powerset, Hive — Facebook. |
| i | **F** | Teskari: minglab arzon commodity PC ishlatgan (H48(e)). |
| j | **F** | Map natijalari Mapper'larning lokal diskida saqlanadi. Faqat Reducer qayta ishga tushadi. |

<div style="page-break-before: always"></div>

### Variant I: vizual sharh

![H45 HDFS](figures/f46_vI_hdfs.svg)

**Qanday o'qiladi.** Chapda bloklar va DataNode'lar jadvali: ko'k katak shu blokning nusxasi shu tugunda turganini bildiradi. Har bir qatorda aynan 3 ta ko'k katak (replication = 3). O'ngda turli buzilish ssenariylarida har bir blokning nechta nusxasi qolgani.

**Shakl va natija.**
- Chapda biror **ustunni** o'chirsangiz (DN3), har bir qatorda kamida bitta ko'k katak qolsa, fayl o'qiladi.
- O'ngda ustun 3 dan past bo'lsa, NameNode shu blokni qayta nusxalaydi. Ustun 1 ga tushsa — xavfli holat, bu blok birinchi navbatda nusxalanadi.
- Ustun **0** ga tushsa (✗), blok yo'qoldi va faylni to'liq o'qib bo'lmaydi. B4 ning uchala nusxasi DN3, DN4, DN5 da edi, aynan shu uch tugun birga buzilganda u yo'qoladi.
- Nusxalar bir-biriga "bog'liq" tugunlarda tursa (bitta rack), bitta muammo hammasini o'chiradi. Shuning uchun HDFS nusxalarni turli rack'larga tarqatadi.

**Imtihon uchun.** "Fayl o'qiladimi?" degan savolga har bir blok uchun alohida javob bering: buzilgan tugunlarni o'chirib, har bir blokdan kamida bitta nusxa qolganini tekshiring.

![H46 Partitioner](figures/f47_vI_partition.svg)

**Qanday o'qiladi.** Har bir ustun bitta Reducer, ichidagi rangli bo'laklar unga tushgan so'zlar. Ustun balandligi — juftliklar soni (ish hajmi). Nuqtali chiziq ideal holat: ish Reducer'lar o'rtasida teng bo'lingan.

**Shakl va natija.**
- Ustunlar balandligi **teng** bo'lsa, yuk muvozanatli. Bu yerda ikkala holatda ham bitta ustun boshqalardan ancha baland.
- Job eng baland ustun tugagandagina tugaydi. R = 4 da ideal chiziq pasaydi, lekin eng baland ustun 440 dan 510 ga **ko'tarildi**: Reducer'lar ko'paydi, lekin job sekinlashdi.
- Eng baland ustunning ko'p qismini bitta so'z (data, 300) egallaydi. Hash so'zlarni taqsimlaydi, ularning chastotasini emas. Bunday "og'ir kalit" qaysi Reducer'ga tushsa, o'sha Reducer sekinlashadi.

**Imtihon uchun.** hash mod R ni har bir so'z uchun hisoblang, keyin juftliklarni Reducer bo'yicha qo'shing. Yuk muvozanatini eng og'ir Reducer bo'yicha baholang, o'rtacha bo'yicha emas.

<div style="page-break-before: always"></div>

### Variant J (Cross-entropy va Deep Learning)

Bu variant 14.5 va 14.6-bo'limlarni qamraydi: sekin o'rganish muammosi raqamlarda, cross-entropy cost va uning gradienti, hosilaning keltirib chiqarilishi va deep learning g'oyasi. Barcha sonlarni 0.001 gacha yaxlitlang.

### H50. Sekin o'rganish: quadratic va cross-entropy [25 ball]
Bitta neyron, kirish x = 1, kerakli javob y = 0, η = 0.4. Ikki xil boshlanish: (i) w = b = 0.5; (ii) w = b = 1.5.
```
z :  0.416  0.884  1      2.238  2.966  3
σ :  0.603  0.708  0.731  0.904  0.951  0.953
```
- (a) Har bir boshlanish uchun z, a, σ'(z) ni toping. Qaysi holatda neyron qattiqroq adashgan?
- (b) Quadratic cost C = (y − a)²/2 uchun ∂C/∂b ni toping (x = 1 bo'lgani uchun ∂C/∂w ham shunga teng).
- (c) Cross-entropy uchun ∂C/∂b ni toping.
- (d) Har bir boshlanish uchun cross-entropy gradienti quadratic'dan necha barobar katta?
- (e) Har bir holat va har bir cost uchun bitta qadam bajaring: yangi w = b, yangi z va a.
- (f) Natijalardan xulosa chiqaring.

### H51. Cross-entropy qiymatlari [15 ball]
4 ta misol: (y, a) = (1, 0.9), (1, 0.6), (0, 0.2), (0, 0.95).
Yordam: ln 0.9 = −0.105, ln 0.6 = −0.511, ln 0.8 = −0.223, ln 0.05 = −2.996, ln 0.001 = −6.908.
- (a) Har bir misol uchun cross-entropy hadini va o'rtacha C ni toping.
- (b) Xuddi shu misollar uchun quadratic cost ½(y − a)² va uning o'rtachasini toping.
- (c) Qaysi misol eng katta hissa qo'shadi? Nima uchun?
- (d) y = 0, a = 0.999 bo'lsa, ikkala cost qancha? Quadratic cost qanday chegaradan oshmaydi?

### H52. Cross-entropy bilan batch gradient [20 ball]
Ikki kirishli neyron: w = (1, −1), b = 0, η = 0.6. Batch (n = 3):
```
x₁ = (1, 0), y₁ = 1      x₂ = (0, 1), y₂ = 1      x₃ = (1, 1), y₃ = 0

z :  −1     0     1      −0.854  0.1    1.054
σ :  0.269  0.5   0.731  0.299   0.525  0.742
ln 0.731 = −0.313,  ln 0.269 = −1.313,  ln 0.5 = −0.693
ln 0.742 = −0.298,  ln 0.299 = −1.207,  ln 0.475 = −0.744
```
- (a) Har bir misol uchun z, a va xato (a − y).
- (b) Cross-entropy cost C.
- (c) ∂C/∂w₁, ∂C/∂w₂, ∂C/∂b.
- (d) w va b ni yangilang.
- (e) Yangi parametrlar bilan C ni qayta hisoblang. Cost kamaydimi?

### H53. Hosila va isbot [15 ball]
- (a) Cross-entropy C haqiqatan cost funksiyasi ekanini ko'rsating: (i) C > 0, (ii) to'g'ri javobga yaqinlashganda C → 0.
- (b) Bitta misol uchun ∂C/∂a ni toping.
- (c) σ'(z) = σ(z)(1 − σ(z)) dan foydalanib, ∂C/∂b = a − y ekanini ko'rsating.
- (d) Nima uchun quadratic cost'da σ'(z) qisqarmaydi va bu qanday muammoga olib keladi?

### H54. Deep Learning [15 ball]
- (a) "Rasmda avtomobil bormi?" degan savolni kamida 4 ta kichik savolga bo'ling. Ulardan birini yana 3 ta oddiyroq savolga bo'ling.
- (b) Ko'p qatlamli tarmoqda birinchi, o'rta va oxirgi qatlamlar nimani taniydi?
- (c) MNIST uchun ikkita tarmoq: 784-30-10 va 784-30-30-30-10. Har birining parametrlari soni?
- (d) Kichik savollarni (masalan, "g'ildirak bormi?") kim yozadi: dasturchimi yoki tarmoqmi? Qanday qilib?
- (e) Nima uchun tarmoq yaxshi ishlasa ham, har bir neyron nima qilayotganini tushunish qiyin?

### H55. True/False [10 ball]
- a. Quadratic cost va sigmoid bilan neyron qattiq adashganda eng tez o'rganadi.
- b. Cross-entropy'da gradient (a − y) ga proporsional.
- c. Cross-entropy cost manfiy bo'lishi mumkin.
- d. Cross-entropy'ga o'tganda BP1 formulasi o'zgaradi, BP2–BP4 esa o'zgarmaydi.
- e. y = 1 va a = 0.1 bo'lsa, cross-entropy y = 1, a = 0.9 dagidan katta.
- f. Cross-entropy ishlatilsa, σ'(z) ≈ 0 bo'lgan chiqish neyroni sekin o'rganadi.
- g. Deep network'da kichik savollarni dasturchi qo'lda belgilaydi.
- h. Ko'p qatlamli tarmoqning birinchi qatlamlari odatda qirra va chiziqlarni taniydi.
- i. Bitta misol uchun quadratic cost ½(y − a)² hech qachon 0.5 dan oshmaydi (y, a ∈ [0, 1]).
- j. Deep learning'da ham og'irliklar backprop va gradient descent bilan o'rganiladi.

<div style="page-break-before: always"></div>

### Variant J javoblari

### H50 javobi
**(a)**
```
           z = w·1 + b    a        σ'(z) = a(1 − a)
(i)   w=b=0.5   1         0.731    0.731·0.269 = 0.197
(ii)  w=b=1.5   3         0.953    0.953·0.047 = 0.045
```
Kerakli javob 0. (ii) da neyron 0.953 deyapti, ya'ni qattiqroq adashgan.

**(b) Quadratic:** ∂C/∂b = (a − y)·σ'(z) = a·σ'(z)
```
(i)   0.731·0.197 = 0.144
(ii)  0.953·0.045 = 0.043
```
Xato kattaroq bo'lgan (ii) holatda gradient **kichikroq**.

**(c) Cross-entropy:** ∂C/∂b = a − y = a
```
(i)   0.731
(ii)  0.953
```
**(d)** (i): 0.731/0.144 = **5.1** barobar, (ii): 0.953/0.043 = **22.2** barobar. Neyron qanchalik to'yingan bo'lsa, farq shunchalik katta.

**(e)** yangi w = b = eski − 0.4·gradient, z = 2·w (chunki x = 1):
```
                 Quadratic                           Cross-entropy
(i)   0.5 − 0.4·0.144 = 0.442              0.5 − 0.4·0.731 = 0.208
      z = 0.884, a = 0.708  (−0.023)       z = 0.416, a = 0.603  (−0.128)
(ii)  1.5 − 0.4·0.043 = 1.483              1.5 − 0.4·0.953 = 1.119
      z = 2.966, a = 0.951  (−0.002)       z = 2.238, a = 0.904  (−0.049)
```
**(f)** Quadratic bilan (ii) holatdagi neyron deyarli joyidan qimirlamadi: a atigi 0.002 ga kamaydi. Bu ma'ruzadagi "150 epoxa davomida plato" holati. Cross-entropy bilan esa u 25 barobar ko'proq siljidi. Cross-entropy'da neyron qattiq adashgan sari tezroq o'rganadi, xuddi odam kabi.

### H51 javobi
**(a)** Had: y = 1 bo'lsa −ln a, y = 0 bo'lsa −ln(1 − a).
```
(1, 0.9):   −ln 0.9         = 0.105
(1, 0.6):   −ln 0.6         = 0.511
(0, 0.2):   −ln(1 − 0.2)    = −ln 0.8  = 0.223
(0, 0.95):  −ln(1 − 0.95)   = −ln 0.05 = 2.996
C = (0.105 + 0.511 + 0.223 + 2.996)/4 = 3.835/4 = 0.959
```
**(b)**
```
½(1 − 0.9)²  = 0.005      ½(1 − 0.6)² = 0.080
½(0 − 0.2)²  = 0.020      ½(0 − 0.95)² = 0.451
O'rtacha = 0.556/4 = 0.139
```
**(c)** (0, 0.95): to'g'ri javob 0, model esa 95% ishonch bilan 1 deyapti. Cross-entropy bunday **ishonchli xato**ni qattiq jazolaydi: bu misolning hissasi 2.996, ya'ni jami cost'ning 78% i.

**(d)** y = 0, a = 0.999:
```
Cross-entropy:  −ln(0.001) = 6.908
Quadratic:      ½·(0.999)² = 0.499
```
Quadratic cost bitta misol uchun hech qachon ½·1² = **0.5** dan oshmaydi, a → 1 bo'lsa ham. Cross-entropy esa chegarasiz o'sadi (a → 1 da −ln(1 − a) → ∞). Shuning uchun model "ishonch bilan xato qilish"dan tezroq qutuladi.

### H52 javobi
**(a)**
```
x₁: z = 1·1 − 1·0 + 0 =  1   →  a = 0.731   a − y = 0.731 − 1 = −0.269
x₂: z = 1·0 − 1·1 + 0 = −1   →  a = 0.269   a − y = 0.269 − 1 = −0.731
x₃: z = 1·1 − 1·1 + 0 =  0   →  a = 0.5     a − y = 0.5 − 0   =  0.5
```
**(b)**
```
C = (−ln 0.731 − ln 0.269 − ln(1 − 0.5))/3
  = (0.313 + 1.313 + 0.693)/3 = 2.319/3 = 0.773
```
**(c)** ∂C/∂wⱼ = (1/n)·Σ xⱼ·(a − y), ∂C/∂b = (1/n)·Σ (a − y):
```
∂C/∂w₁ = (1·(−0.269) + 0·(−0.731) + 1·0.5)/3 =  0.231/3 =  0.077
∂C/∂w₂ = (0·(−0.269) + 1·(−0.731) + 1·0.5)/3 = −0.231/3 = −0.077
∂C/∂b  = (−0.269 − 0.731 + 0.5)/3            = −0.5/3   = −0.167
```
**(d)**
```
w₁ = 1 − 0.6·0.077    = 0.954
w₂ = −1 + 0.6·0.077   = −0.954
b  = 0 + 0.6·0.167    = 0.100
```
**(e)**
```
x₁: z = 0.954 + 0.1            =  1.054  →  a = 0.742  →  −ln 0.742       = 0.298
x₂: z = −0.954 + 0.1           = −0.854  →  a = 0.299  →  −ln 0.299       = 1.207
x₃: z = 0.954 − 0.954 + 0.1    =  0.1    →  a = 0.525  →  −ln(1 − 0.525)  = 0.744
C = (0.298 + 1.207 + 0.744)/3 = 2.249/3 = 0.750       (0.773 → 0.750, kamaydi ✓)
```
x₃ uchun cost oshdi (0.693 → 0.744): b oshgani uchun hamma chiqishlar ko'tarildi. Lekin x₁ va x₂ dagi yutuq kattaroq, shuning uchun o'rtacha cost kamaydi.

### H53 javobi
**(a)** (i) a ∈ (0, 1), shuning uchun ln a < 0 va ln(1 − a) < 0. Qavs ichi manfiy, oldidagi minus ishorasi C ni musbat qiladi. (ii) y = 1, a → 1: C = −ln a → −ln 1 = 0. y = 0, a → 0: C = −ln(1 − a) → 0.

**(b)** C = −[y·ln a + (1 − y)·ln(1 − a)]:
```
∂C/∂a = −[y/a − (1 − y)/(1 − a)]
      = −[y(1 − a) − a(1 − y)] / (a(1 − a))
      = (a − y)/(a(1 − a))
```
**(c)**
```
∂C/∂b = (∂C/∂a)·(∂a/∂z)·(∂z/∂b) = (a − y)/(a(1 − a)) · a(1 − a) · 1 = a − y
```
Maxrajdagi a(1 − a) σ'(z) ga teng, shuning uchun ular qisqarib ketadi.

**(d)** Quadratic'da ∂C/∂a = a − y, maxraj yo'q. Shuning uchun ∂C/∂b = (a − y)·σ'(z) da σ'(z) ko'paytuvchi bo'lib qoladi. Neyron to'yinsa (a ≈ 0 yoki 1), σ'(z) ≈ 0, ya'ni xato katta bo'lsa ham gradient deyarli 0. Bu sekin o'rganish (learning slowdown) muammosi (H50).

### H54 javobi
**(a)** Masalan:
```
Rasmda avtomobil bormi?
├── Pastda g'ildiraklar bormi?
├── Oynalar bormi?
├── Faralar bormi?
└── Kuzov (to'rtburchak tana) bormi?
     ↳ "G'ildirak bormi?" → Doira shakli bormi?
                           Qora rezina chegara bormi?
                           O'rtada disk bormi?
```
Har bir keyingi savol oddiyroq bo'ladi va oxirida piksellar darajasidagi qirra va chiziqlarga yetib boradi.

**(b)**
```
Birinchi qatlamlar:  oddiy narsalar — qirralar, chiziqlar, burchaklar
O'rta qatlamlar:     ularni birlashtirib shakllar — doira, g'ildirak, oyna
Oxirgi qatlamlar:    butun obyekt haqida qaror — "avtomobil bor / yo'q"
```
**(c)**
```
784-30-10:          784·30 + 30 + 30·10 + 10                           = 23 860
784-30-30-30-10:    784·30 + 30 + 30·30 + 30 + 30·30 + 30 + 30·10 + 10 = 25 720
```
Ikkita qo'shimcha yashirin qatlam atigi 1860 ta parametr qo'shadi (+8%), lekin tarmoqqa masalani bosqichma-bosqich bo'lish imkonini beradi.

**(d)** Dasturchi faqat tuzilmani (qatlamlar soni va o'lchami) tanlaydi. Har bir neyron qaysi "kichik savol"ga javob berishini **tarmoq o'zi** o'rganadi: backprop gradientni hisoblaydi, gradient descent og'irliklarni yangilaydi.

**(e)** Og'irliklar avtomatik o'rganilgan va har bir neyron minglab og'irliklarning birgalikdagi natijasi. Neyronning roli odam tushunadigan bitta tushunchaga ("g'ildirak") aniq mos kelmasligi mumkin. Tadqiqotchilar buni vizualizatsiya orqali o'rganishadi, lekin to'liq tushunish hali ham qiyin.

### H55 javobi
| | Javob | Izoh |
|---|---|---|
| a | **F** | Aksincha: qattiq adashganda σ'(z) ≈ 0, shuning uchun juda sekin o'rganadi (H50(b)). |
| b | **T** | ∂C/∂b = a − y, ∂C/∂wⱼ = xⱼ·(a − y). |
| c | **F** | Har bir had −ln(son ∈ (0, 1)) > 0, shuning uchun C > 0 (H53(a)). |
| d | **T** | Faqat chiqish qatlamidagi δᴸ = a − y bo'ladi. Ichki qatlamlar formulasi o'zgarmaydi. |
| e | **T** | −ln 0.1 = 2.303 > −ln 0.9 = 0.105. |
| f | **F** | Chiqish qatlamida σ'(z) qisqarib ketadi, shuning uchun to'yingan chiqish neyroni ham tez o'rganadi. |
| g | **F** | Tarmoq ularni o'zi o'rganadi (H54(d)). |
| h | **T** | Vizualizatsiyalar shuni ko'rsatadi (H54(b)). |
| i | **T** | \|y − a\| ≤ 1, shuning uchun ½(y − a)² ≤ 0.5 (H51(d)). |
| j | **T** | Deep tarmoqlar ham xuddi shu algoritmlar bilan o'qitiladi, faqat qatlamlar ko'proq. |

<div style="page-break-before: always"></div>

### Variant J: vizual sharh

![H50 o'rganish egri chiziqlari](figures/f48_vJ_learning.svg)

**Qanday o'qiladi.** H50 dagi neyron 300 epoxa davomida o'qitilgan. Vertikal o'qda neyron chiqishi a, maqsad y = 0 (yashil chiziq). Ko'k — quadratic cost, to'q sariq — cross-entropy. Uzluksiz chiziqlar w = b = 0.5 dan, uzuq chiziqlar w = b = 1.5 dan boshlangan.

**Shakl va natija.**
- Ko'k uzuq chiziq boshida **deyarli gorizontal** (plato): neyron 0.953 da to'yingan, σ'(z) ≈ 0.045, gradient juda kichik. Birinchi 25–30 epoxada u deyarli joyidan qimirlamaydi. Ma'ruzadagi "neyron xato qilsa ham sekin o'rganadi" degan holat shu.
- To'q sariq chiziqlar ikkala startdan ham **darhol tik tushadi**. Cross-entropy'da gradient a − y, σ'(z) qisqarib ketgan. Neyron qanchalik qattiq adashsa, shunchalik tez o'rganadi.
- To'q sariq uzuq chiziq uzluksizidan biroz orqada, lekin ko'k uzuq chiziq ko'k uzluksizidan ancha orqada qolgan. Yomon boshlanish quadratic cost'ga juda qimmatga tushadi, cross-entropy'ga deyarli ta'sir qilmaydi.
- O'rganish egri chizig'ining boshidagi plato yomon boshlanish yoki noto'g'ri cost'ning belgisi. Cost'ni almashtirish yoki og'irliklarni boshqacha boshlash kerak.

**Imtihon uchun.** "Nima uchun cross-entropy tezroq o'rganadi?" degan savolga javob: ∂C/∂w = x(a − y), unda σ'(z) yo'q, shuning uchun to'yingan neyron ham katta gradient oladi.

![H51 cost egri chiziqlari](figures/f49_vJ_costs.svg)

**Qanday o'qiladi.** Bitta misolning cost'i model chiqishi a ga qarab. Chapda to'g'ri javob y = 1, o'ngda y = 0. Nuqtalar H51 dagi misollar.

**Shakl va natija.**
- Ikkala cost ham to'g'ri javobda (chapda a = 1, o'ngda a = 0) **nolga** tushadi.
- Quadratic (ko'k) cost **0.5 dan oshmaydi** (nuqtali chiziq). Model 99.9% ishonch bilan xato qilsa ham, jazo kichik bo'lib qoladi.
- Cross-entropy (to'q sariq) noto'g'ri tomonga qarab **cheksiz** o'sadi. O'ngdagi a = 0.95 nuqtasi 2.996 hissa qo'shadi, bu H51 dagi jami cost'ning 78% i. Ishonchli xato qattiq jazolanadi.
- Egri chiziqning tikligi gradientning kattaligi. Cross-entropy egri chizig'i xato tomonida tik, shuning uchun u yerda gradient katta va model tez tuzatiladi.

**Imtihon uchun.** y = 1 da had −ln a, y = 0 da −ln(1 − a). O'rtacha cost'ga qaysi misol ko'p hissa qo'shganini so'rashsa, a to'g'ri javobdan eng uzoq bo'lgan misolni toping.

<div style="page-break-before: always"></div>

### Variant K (RNN va NLP)

Bu variant 11- va 12-hafta ma'ruzalari asosida tuzilgan (nazariya 19-bo'limda): RNN, vanishing/exploding gradient, LSTM va GRU, matnni oldindan qayta ishlash, BoW va TF-IDF, word embeddings, BPE va WordPiece tokenizatsiyasi.

### H56. RNN forward pass [15 ball]
Skalyar RNN: hₜ = tanh(w_h·hₜ₋₁ + w_x·xₜ), yₜ = w_y·hₜ. Parametrlar: w_x = 1, w_h = 0.5, w_y = 2, h₀ = 0. Kirish ketma-ketligi x = (1, 0, −1). Natijalarni 3 xonagacha yaxlitlang.
```
z      :  1      0.381   −0.818
tanh(z):  0.762  0.364   −0.674
```
- (a) h₁, h₂, h₃ va y₁, y₂, y₃ ni toping.
- (b) x₂ = 0 bo'lsa ham h₂ nolga teng emas. Nima uchun?
- (c) Bu RNN'da nechta parametr bor? Ketma-ketlik uzunligi 100 bo'lsa-chi?
- (d) Quyidagi masalalar RNN'ning qaysi turiga mos keladi (one-to-many, many-to-one, many-to-many)? Sentiment analysis, rasmga izoh yozish (image captioning), mashina tarjimasi, har bir so'zga POS teg qo'yish.

### H57. Vanishing va exploding gradient [15 ball]
Ma'ruzadagi soddalashtirilgan model: boshqa og'irliklar hisobga olinmaydi, birinchi kirish x₁ oxirgi qadamga yetguncha w_h ga N marta ko'paytiriladi.
- (a) w_h = 2 va N = 3 bo'lsa, x₁ necha marta kattalashadi?
- (b) w_h = 1.2 va w_h = 0.8 uchun N = 10 va N = 30 da w_hᴺ ni toping (4 xonagacha). Yordam: 1.2¹⁰ = 6.1917, 0.8¹⁰ = 0.1074.
- (c) Qaysi holat exploding, qaysi biri vanishing gradient? Har biri o'qitishga qanday ta'sir qiladi?
- (d) Ma'ruzada aytilganidek, nima uchun |w_h| ni 1 dan kichik qilib qo'yish muammoni hal qilmaydi?
- (e) RNN'ning 2 ta afzalligi va 2 ta kamchiligini yozing.

### H58. LSTM va GRU [15 ball]
Bitta LSTM yacheykasi (skalyar). Gate'larning kirish qiymatlari (σ yoki tanh dan oldingi) berilgan, oldingi cell holati cₜ₋₁ = 0.8.
```
fₜ = σ(z_f)    iₜ = σ(z_i)    c̃ₜ = tanh(z_c)    oₜ = σ(z_o)
cₜ = fₜ·cₜ₋₁ + iₜ·c̃ₜ           hₜ = oₜ·tanh(cₜ)

z_f = 2,  z_i = 0,  z_c = 1,  z_o = 1

σ(2) = 0.881   σ(0) = 0.5   σ(1) = 0.731   σ(−3) = 0.047
tanh(1) = 0.762   tanh(1.086) = 0.795   tanh(0.419) = 0.396
```
- (a) fₜ, iₜ, c̃ₜ, oₜ, cₜ va hₜ ni toping.
- (b) Endi z_f = −3 bo'lsin (qolganlari o'zgarmaydi). cₜ va hₜ ni toping. Forget gate nima qildi?
- (c) Kirish o'lchami d = 10, yashirin holat o'lchami n = 20. Oddiy RNN, LSTM va GRU'da nechtadan parametr bor? (Har bir "blok" n×(n + d) og'irlik va n ta bias'ga ega. LSTM'da 4 ta, GRU'da 3 ta, RNN'da 1 ta shunday blok.)
- (d) LSTM nima uchun vanishing gradient muammosini yumshatadi? GRU uning qaysi qismlaridan voz kechgan?

### H59. Matnni qayta ishlash, BoW va TF-IDF [20 ball]
To'rtta hujjat (tinish belgilari olib tashlangan, hammasi kichik harfda):
```
D1: data is big
D2: big data is big data
D3: cloud is fun
D4: data cloud is new data
```
TF(t, d) = (t ning d dagi soni)/(d dagi so'zlar soni), IDF(t) = ln(N/df(t)).
Yordam: ln 4 = 1.386, ln 2 = 0.693, ln(4/3) = 0.288, ln 1 = 0.
- (a) Lug'atni (vocabulary) birinchi uchrash tartibida yozing. "cloud" so'zining one-hot vektori qanday?
- (b) Har bir hujjatning BoW vektorini yozing.
- (c) Har bir so'zning IDF qiymatini toping.
- (d) D2 va D4 uchun TF-IDF vektorlarini toping (3 xonagacha).
- (e) "is" ning TF-IDF qiymati hamma joyda qancha? Bu stop word removal bilan qanday bog'liq?
- (f) BoW bo'yicha "big data is big data" va "data is big data big" bir xil vektor beradimi? Bu nimani ko'rsatadi?
- (g) Stemming va lemmatization "studies", "better", "running" so'zlarini qanday o'zgartiradi?

### H60. Word embeddings [10 ball]
3 o'lchamli embedding'lar (koordinatalar taxminan: "qirollik", "jins", "inson"):
```
king     ( 0.9,  0.8,  0.7)        queen    ( 0.9, −0.8,  0.7)
man      ( 0.1,  0.9,  0.8)        princess ( 0.7, −0.9,  0.4)
woman    ( 0.2, −0.7,  0.9)        apple    ( 0.0,  0.1, −0.9)
```
- (a) v = king − man + woman ni hisoblang.
- (b) v dan queen, princess, woman, apple gacha Evklid masofasining kvadratini toping. v ga qaysi so'z eng yaqin?
- (c) One-hot vektorlarda ixtiyoriy ikki xil so'z orasidagi masofa qancha? Nima uchun one-hot "king" va "queen" ning o'xshashligini ko'rsata olmaydi?
- (d) Word2Vec kabi statik embedding'lar "bank" (daryo qirg'og'i va moliya muassasasi) so'zini qanday ifodalaydi? BERT bu muammoni qanday hal qiladi?

### H61. BPE tokenizatsiyasi [20 ball]
Training korpusi (so'z va uning soni), 17 ta so'z:
```
cats ×5    hats ×4    cat ×2    mat ×3    mats ×1    sea ×2
```
So'zlar alohida-alohida harflarga bo'lingan, birlashtirish faqat so'z ichida.
- (a) Boshlang'ich lug'at (harflar) va har bir harfning umumiy soni.
- (b) 1-iteratsiya: barcha qo'shni juftliklarning (vaznli) sonini toping. Qaysi juftlik birlashadi?
- (c) 2-, 3- va 4-iteratsiyalarni bajaring. O'rganilgan merge ro'yxatini va 4 ta merge'dan keyingi korpusni yozing.
- (d) O'rganilgan qoidalar bilan "mats", "chats", "bat" so'zlarini tokenlarga ajrating.
- (e) Byte-level BPE nima uchun hech qachon [UNK] bermaydi? Uning kamchiligi nima?

### H62. WordPiece [15 ball]
H61 dagi korpus. WordPiece so'zni birinchi harf va ## bilan belgilangan keyingi harflarga ajratadi: cats → c ##a ##t ##s.
score(a, b) = count(ab)/(count(a)·count(b)).
- (a) Har bir boshlang'ich birlikning sonini toping.
- (b) 1-iteratsiya: s + ##e, ##t + ##s, ##a + ##t, c + ##a juftliklarining score'ini toping. Qaysi biri birlashadi? BPE nima tanlagan edi?
- (c) 2-iteratsiyada ##t + ##s va se + ##a score'lari qancha? Qaysi biri birlashadi?
- (d) Lug'at: c h m s ##a ##t ##s ##e se ##ts. Longest-match-first bilan "cats", "seat", "sets", "bat" ni tokenlarga ajrating.

### H63. True/False [10 ball]
- a. RNN har bir vaqt qadamida bir xil og'irliklardan foydalanadi.
- b. RNN'ning parametrlar soni kirish ketma-ketligi uzunligiga qarab oshadi.
- c. LSTM'da 3 ta gate bor: input, output va forget.
- d. GRU'da LSTM'dan ko'proq parametr bor.
- e. Stemming har doim lug'atda bor so'z qaytaradi.
- f. One-hot vektorlar zich (dense) va past o'lchamli.
- g. TF-IDF so'zlar tartibini hisobga oladi.
- h. Hamma hujjatda uchraydigan so'zning IDF qiymati 0.
- i. WordPiece eng ko'p uchraydigan juftlikni birlashtiradi.
- j. Subword tokenizatsiya lug'at hajmi va ketma-ketlik uzunligi o'rtasidagi murosadir.

<div style="page-break-before: always"></div>

### Variant K javoblari

### H56 javobi
**(a)**
```
t = 1:  z₁ = 0.5·0 + 1·1        = 1         h₁ = 0.762    y₁ = 2·0.762    = 1.524
t = 2:  z₂ = 0.5·0.762 + 1·0    = 0.381     h₂ = 0.364    y₂ = 2·0.364    = 0.728
t = 3:  z₃ = 0.5·0.364 + 1·(−1) = −0.818    h₃ = −0.674   y₃ = 2·(−0.674) = −1.348
```
**(b)** h₂ faqat x₂ ga emas, oldingi holat h₁ ga ham bog'liq: z₂ = w_h·h₁. RNN'ning "xotirasi" shu: x₁ = 1 haqidagi ma'lumot h₁ orqali keyingi qadamga o'tdi. Lekin u har qadamda w_h = 0.5 ga ko'payib susayadi (0.762 → 0.381).

**(c)** Uchta parametr: w_x, w_h, w_y (bias'lar bo'lsa, ular ham). Ketma-ketlik uzunligi 100 bo'lsa ham parametrlar soni **o'zgarmaydi**: har bir vaqt qadamida bir xil og'irliklar ishlatiladi.

**(d)**
```
Sentiment analysis       many-to-one    (butun matn → bitta baho)
Image captioning         one-to-many    (bitta rasm → so'zlar ketma-ketligi)
Mashina tarjimasi        many-to-many   (bir tildagi gap → boshqa tildagi gap)
POS tagging              many-to-many   (har bir so'z → bitta teg, uzunliklar teng)
```

### H57 javobi
**(a)** x₁·2·2·2 = x₁·2³ = **8·x₁**. Ma'ruzadagi misol: 50 ta yacheyka bo'lsa, 2⁵⁰ ≈ 1.13·10¹⁵.

**(b)**
```
           N = 10     N = 30
w = 1.2    6.1917     237.3763       (1.2³⁰ = (1.2¹⁰)³)
w = 0.8    0.1074     0.0012         (0.8³⁰ = (0.8¹⁰)³)
```
**(c)** w = 1.2 → **exploding**: gradient juda katta bo'ladi, gradient descent juda katta qadamlar tashlaydi va minimum atrofida "sakrab yuradi". w = 0.8 → **vanishing**: gradient nolga yaqin, uzoqdagi qadamlarning og'irliklari deyarli yangilanmaydi va tarmoq uzoq bog'liqliklarni o'rgana olmaydi. Ikkala holat ham N ga eksponensial bog'liq: N = 10 dan 30 ga o'tganda farq juda keskinlashdi.

**(d)** |w_h| < 1 bo'lsa exploding yo'qoladi, lekin uning o'rniga vanishing paydo bo'ladi (ma'ruzada 0.5⁵⁰ ≈ 8.9·10⁻¹⁶). w_h = 1 ga juda yaqin qiymat esa amalda saqlanib qolmaydi. Shuning uchun boshqa arxitektura (LSTM, GRU) kerak.

**(e)** Afzalliklari: istalgan uzunlikdagi kirishni qayta ishlaydi; model hajmi kirish uzunligiga bog'liq emas; har bir qadamda bir xil og'irliklar (simmetriya); nazariy jihatdan uzoq oldingi qadamlardagi ma'lumotdan foydalana oladi. Kamchiliklari: hisoblash ketma-ket bo'lgani uchun sekin; amalda uzoq oldingi qadamlardagi ma'lumotga erishish qiyin (vanishing gradient).

### H58 javobi
**(a)**
```
fₜ = σ(2) = 0.881    iₜ = σ(0) = 0.5    c̃ₜ = tanh(1) = 0.762    oₜ = σ(1) = 0.731
cₜ = 0.881·0.8 + 0.5·0.762 = 0.705 + 0.381 = 1.086
hₜ = 0.731·tanh(1.086) = 0.731·0.795 = 0.581
```
**(b)**
```
fₜ = σ(−3) = 0.047
cₜ = 0.047·0.8 + 0.5·0.762 = 0.038 + 0.381 = 0.419
hₜ = 0.731·tanh(0.419) = 0.731·0.396 = 0.289
```
Forget gate eski xotirani deyarli o'chirib tashladi: cₜ₋₁ = 0.8 dan faqat 0.038 qoldi, cell holati asosan yangi ma'lumotdan (0.381) iborat. f ≈ 1 bo'lsa xotira saqlanadi, f ≈ 0 bo'lsa unutiladi.

**(c)** Bitta blok: n·(n + d) + n = 20·30 + 20 = 620.
```
RNN:   1 × 620 =  620
GRU:   3 × 620 = 1860
LSTM:  4 × 620 = 2480
```
**(d)** LSTM'da cell holati cₜ = fₜ·cₜ₋₁ + iₜ·c̃ₜ deyarli chiziqli yo'l bilan uzatiladi: har qadamda w_h ga ko'paytirish va tanh dan o'tish yo'q, faqat fₜ ga ko'paytiriladi. f ≈ 1 bo'lsa, ma'lumot va gradient ko'p qadam davomida susaymasdan o'tadi. Tarmoq qachon eslab qolish va qachon unutishni o'zi o'rganadi. GRU'da alohida cell holati (context vector) va output gate yo'q, shuning uchun parametrlari kam, natijalari esa ko'p masalalarda LSTM'ga yaqin.

### H59 javobi
**(a)** Lug'at: [data, is, big, cloud, fun, new], 6 ta so'z. cloud → **[0, 0, 0, 1, 0, 0]**.

**(b)**
```
        data  is  big  cloud  fun  new
D1  =  [ 1    1    1     0     0    0 ]
D2  =  [ 2    1    2     0     0    0 ]
D3  =  [ 0    1    0     1     1    0 ]
D4  =  [ 2    1    0     1     0    1 ]
```
**(c)** N = 4:
```
data   df = 3 (D1, D2, D4)   IDF = ln(4/3) = 0.288
is     df = 4                IDF = ln 1    = 0
big    df = 2 (D1, D2)       IDF = ln 2    = 0.693
cloud  df = 2 (D3, D4)       IDF = ln 2    = 0.693
fun    df = 1                IDF = ln 4    = 1.386
new    df = 1                IDF = ln 4    = 1.386
```
**(d)** D2 va D4 da 5 tadan so'z bor:
```
D2:  data 2/5·0.288 = 0.115   is 0   big 2/5·0.693 = 0.277
     TF-IDF = [0.115, 0, 0.277, 0, 0, 0]

D4:  data 2/5·0.288 = 0.115   is 0   cloud 1/5·0.693 = 0.139   new 1/5·1.386 = 0.277
     TF-IDF = [0.115, 0, 0, 0.139, 0, 0.277]
```
D4 da "data" ikki marta uchrasa ham, uning TF-IDF qiymati bir marta uchragan "new" nikidan kichik: "data" deyarli hamma hujjatda bor, "new" esa faqat D4 da. TF-IDF hujjatni boshqalardan **ajratib turadigan** so'zlarga katta og'irlik beradi.

**(e)** "is" hamma hujjatda bor: IDF = ln(4/4) = 0, shuning uchun TF-IDF ham hamma joyda **0**. TF-IDF stop word'larni avtomatik ravishda "o'chirib qo'yadi". Stop word removal esa buni oldindan, ro'yxat bo'yicha qiladi.

**(f)** Ha, ikkalasi ham [2, 1, 2, 0, 0, 0]. BoW so'zlar **tartibini** hisobga olmaydi: matn "so'zlar xaltasi" sifatida ko'riladi. Masalan, "dog bites man" va "man bites dog" ham bir xil vektor beradi.

**(g)**
```
           Stemming (qoida bo'yicha)    Lemmatization (lug'at va ma'no bo'yicha)
studies    studi                        study
better     better                       good
running    run                          run
```
Stemming tez, lekin lug'atda yo'q so'z berishi mumkin ("studi"). Lemmatization sekinroq, lekin doim haqiqiy so'z qaytaradi va "better → good" kabi bog'liqlikni ham biladi.

### H60 javobi
**(a)**
```
v = (0.9 − 0.1 + 0.2,  0.8 − 0.9 − 0.7,  0.7 − 0.8 + 0.9) = (1.0, −0.8, 0.8)
```
**(b)**
```
queen:     (0.1)² + 0² + (0.1)²         = 0.02
princess:  (0.3)² + (0.1)² + (0.4)²     = 0.26
woman:     (0.8)² + (0.1)² + (0.1)²     = 0.66
apple:     (1.0)² + (0.9)² + (1.7)²     = 4.70
```
Eng yaqini **queen**. "man" ni ayirib, "woman" ni qo'shganda faqat "jins" koordinatasi o'zgardi (0.8 → −0.8), "qirollik" esa saqlanib qoldi.

**(c)** Ikki xil one-hot vektor faqat ikki o'rinda farq qiladi, shuning uchun masofa kvadrati har doim 2 (masofa √2), skalyar ko'paytma esa 0. Ya'ni one-hot'da "king" "queen" ga ham, "apple" ga ham bir xil uzoqlikda. Bundan tashqari, vektor o'lchami lug'at hajmiga teng (juda katta va siyrak).

**(d)** Statik embedding'da har bir so'zga **bitta** vektor to'g'ri keladi, shuning uchun "bank" ning ikki ma'nosi bitta vektorga aralashib ketadi (polisemiya hisobga olinmaydi). BERT, GPT kabi transformer modellar attention orqali har bir so'zning vektorini gapdagi **kontekstga** qarab hisoblaydi: "river bank" va "bank account" dagi "bank" har xil vektor oladi.

### H61 javobi
**(a)** Boshlang'ich lug'at: {a, c, e, h, m, s, t}.
```
a: 17   t: 15   s: 12   c: 7   h: 4   m: 4   e: 2
```
(s: cats 5 + hats 4 + mats 1 + sea 2 = 12)

**(b) 1-iteratsiya**
```
a + t   cats 5 + hats 4 + cat 2 + mat 3 + mats 1 = 15
t + s   cats 5 + hats 4 + mats 1                 = 10
c + a   cats 5 + cat 2                           =  7
h + a   4          m + a   3 + 1 = 4
s + e   2          e + a   2
```
Birlashadi: **a + t → at** (15).

**(c)**
```
2-iteratsiya:  at + s = 10,  c + at = 7,  h + at = 4,  m + at = 4,
               s + e = 2,  e + a = 2
               → at + s → ats
3-iteratsiya:  c + ats = 5,  h + ats = 4,  m + at = 3,  c + at = 2,
               s + e = 2,  e + a = 2,  m + ats = 1
               → c + ats → cats
4-iteratsiya:  h + ats = 4,  m + at = 3,  c + at = 2, ...
               → h + ats → hats

Merge ro'yxati:  1. a t → at   2. at s → ats   3. c ats → cats   4. h ats → hats

Korpus:  cats ×5   hats ×4   c|at ×2   m|at ×3   m|ats ×1   s|e|a ×2
```
Eng ko'p uchragan ikki so'z (cats, hats) bitta tokenga aylandi. "sea" esa harflarga bo'lingancha qoldi.

**(d)** Qoidalar o'rganilgan tartibda qo'llanadi:
```
mats:   m a t s  →(1) m at s  →(2) m ats       →  m | ats
chats:  c h a t s →(1) c h at s →(2) c h ats    →  c | h | ats
        (3-qoida c+ats ishlamaydi: c va ats qo'shni emas)
bat:    b a t    →(1) b at                      →  b | at
```
**(e)** Byte-level BPE'ning boshlang'ich lug'ati 256 ta baytdan iborat. Har qanday matn (istalgan til, emoji, kod) UTF-8 baytlar ketma-ketligi, shuning uchun u doim ma'lum tokenlarga bo'linadi. Kamchiligi: training'da kam uchragan yozuvdagi (masalan, o'zbek lotin yozuvidagi maxsus tutuq belgisi, U+02BB) matnlar ko'p mayda bayt bo'laklariga bo'linadi. Ketma-ketlik uzunlashadi va qimmatlashadi.

### H62 javobi
**(a)**
```
c: 7   h: 4   m: 4   s: 2   ##a: 17   ##t: 15   ##s: 10   ##e: 2
```
s va ##s boshqa-boshqa birlik: so'z boshidagi s faqat "sea" da (2), so'z ichidagi ##s esa cats, hats, mats da (10).

**(b)**
```
s + ##e     2/(2·2)    = 0.5
##t + ##s   10/(15·10) = 0.0667
##a + ##t   15/(17·15) = 0.0588
c + ##a     7/(7·17)   = 0.0588
```
Birlashadi: **s + ##e → se** (0.5). BPE eng ko'p uchragan a + t ni (15) tanlagan edi. WordPiece esa sonni emas, qismlar bir-biridan qanchalik "ajralmas" ekanini baholaydi: s va ##e faqat birga uchraydi.

**(c)**
```
##t + ##s   10/(15·10) = 0.0667
se + ##a    2/(2·17)   = 0.0588
```
Birlashadi: **##t + ##s → ##ts**. ##a juda ko'p uchraydi (17), shuning uchun u qatnashgan juftliklar jazolanadi.

**(d)** Har safar so'zning boshidan eng uzun mos keladigan bo'lak olinadi:
```
cats:  cats ✗ cat ✗ ca ✗ c ✓    ##ats ✗ ##at ✗ ##a ✓    ##ts ✓     →  c ##a ##ts
seat:  seat ✗ sea ✗ se ✓        ##at ✗ ##a ✓            ##t ✓      →  se ##a ##t
sets:  sets ✗ set ✗ se ✓        ##ts ✓                             →  se ##ts
bat:   b lug'atda yo'q                                             →  [UNK]
```
WordPiece'da bitta noma'lum harf butun so'zni [UNK] ga aylantiradi. Byte-level BPE'da bunday bo'lmaydi.

### H63 javobi
| | Javob | Izoh |
|---|---|---|
| a | **T** | Bir xil W har bir vaqt qadamida qayta ishlatiladi (H56(c)). |
| b | **F** | Parametrlar soni ketma-ketlik uzunligiga bog'liq emas. |
| c | **T** | Input, output va forget gate, ular cell holatini boshqaradi. |
| d | **F** | GRU'da output gate va alohida cell holati yo'q: parametrlari kamroq (H58(c): 1860 va 2480). |
| e | **F** | Stemming lug'atda yo'q so'z berishi mumkin ("studi"). Doim haqiqiy so'z qaytaradigani lemmatization. |
| f | **F** | Aksincha: one-hot siyrak (sparse) va o'lchami lug'at hajmiga teng. Zich, past o'lchamli vektorlar embedding'lar. |
| g | **F** | TF-IDF ham BoW kabi tartibni hisobga olmaydi. |
| h | **T** | IDF = ln(N/N) = ln 1 = 0 (H59(e)). |
| i | **F** | Bu BPE. WordPiece count(ab)/(count(a)·count(b)) score'i eng katta juftlikni tanlaydi (H62(b)). |
| j | **T** | Harflar: kichik lug'at, uzun ketma-ketlik. So'zlar: katta lug'at, [UNK]. Subword ularning o'rtasida. |

<div style="page-break-before: always"></div>

### Variant K: vizual sharh

![H56 RNN](figures/f50_vK_rnn.svg)

**Qanday o'qiladi.** Chapda H56 dagi RNN vaqt bo'yicha "yoyilgan": har bir to'rtburchak bitta vaqt qadami, lekin uchalasi ham **bitta** yacheyka va bir xil og'irliklar (w_x, w_h, w_y). To'q sariq strelkalar yashirin holatni keyingi qadamga uzatadi. O'ngda faqat x₁ = 1 berilib, keyin nollar kelganda hₜ qanday o'zgarishi ko'rsatilgan.

**Shakl va natija.**
- Gorizontal to'q sariq strelkalar RNN'ni oddiy tarmoqdan ajratib turadi: har bir chiqish oldingi barcha kirishlarga bog'liq.
- O'ngdagi egri chiziq **tez tushsa** (w_h = 0.5), tarmoq x₁ ni bir necha qadamdan keyin "unutadi": h₅ ≈ 0.05. Sekin tushsa (w_h = 0.95), xotira uzoqroq saqlanadi.
- Egri chiziq qanchalik tik tushsa, uzoq bog'liqliklarni (masalan, gap boshidagi ega va oxiridagi fe'l) o'rganish shunchalik qiyin.

**Imtihon uchun.** hₜ ni hisoblashda avval z = w_h·hₜ₋₁ + w_x·xₜ ni toping, keyin tanh jadvalidan foydalaning. Oldingi qadamdagi yaxlitlangan h ni keyingi qadamda ishlating.

![H57 gradient](figures/f51_vK_gradient.svg)

**Qanday o'qiladi.** x₁ ning (va unga bog'liq gradientning) ko'paytuvchisi w_hᴺ yacheykalar soni N ga qarab, vertikal o'q logarifmik. Yuqoridagi pushti soha exploding, pastdagi havorang soha vanishing.

**Shakl va natija.**
- Log shkalada w_hᴺ **to'g'ri chiziq** bo'lib chiqadi: o'sish yoki kamayish eksponensial. Chiziq qanchalik tik bo'lsa, muammo shunchalik tez paydo bo'ladi.
- w_h > 1 bo'lsa chiziq yuqoriga, w_h < 1 bo'lsa pastga ketadi. Faqat w_h = 1 da gorizontal qoladi, lekin amalda bunday aniq qiymatni saqlab bo'lmaydi.
- 1.2 va 0.8 birga yaqin ko'rinadi, lekin N = 30 da biri 237 ga, ikkinchisi 0.0012 ga yetadi: ularning farqi 190 000 martadan ko'p.
- Shu sababli oddiy RNN qisqa ketma-ketliklarda ishlaydi, uzunlarida esa LSTM/GRU kerak.

**Imtihon uchun.** "Nima uchun w_h ni 1 dan kichik qilish yechim emas?" degan savolga: exploding yo'qoladi, lekin vanishing paydo bo'ladi.

![H58 LSTM](figures/f52_vK_lstm.svg)

**Qanday o'qiladi.** Chapda yangi cell holati cₜ ikki qismdan iborat: ko'k qism eski xotiradan qolgani (f·cₜ₋₁), yashil qism yangi ma'lumot (i·c̃). Nuqtali chiziq eski holat cₜ₋₁ = 0.8. Romb yacheyka chiqishi hₜ. O'ngda bir xil o'lchamli uchta arxitekturaning parametrlar soni.

**Shakl va natija.**
- Ko'k qism **katta** bo'lsa (f ≈ 0.88), xotira saqlangan: cₜ eskisidan ham oshdi. Ko'k qism deyarli **yo'q** bo'lsa (f ≈ 0.05), eski xotira o'chirilgan va cₜ faqat yangi ma'lumotdan iborat.
- Yashil qism ikkala ustunda bir xil: input gate va yangi ma'lumot o'zgarmagan. Farqni faqat forget gate yaratdi.
- O'ngda ustunlar 1 : 3 : 4 nisbatda. Bu bloklar soni: RNN'da bitta, GRU'da uchta, LSTM'da to'rtta. GRU LSTM'dan 25% kam parametrga ega.

**Imtihon uchun.** cₜ = f·cₜ₋₁ + i·c̃ ni ikki qism sifatida yozing: qaysi gate nimani boshqarayotgani darhol ko'rinadi.

![H59 va H60](figures/f53_vK_tfidf_emb.svg)

**Qanday o'qiladi (chap).** Qatorlar hujjatlar, ustunlar so'zlar, katak rangi TF-IDF qiymati: qancha to'q bo'lsa, so'z shu hujjat uchun shuncha muhim.

**Shakl va natija.**
- To'liq **oq ustun** ("is") hamma hujjatda uchraydigan so'z: IDF = 0. Bu stop word'larning belgisi.
- Qatorda bitta to'q katak bo'lsa (D3 da "fun"), shu so'z hujjatni boshqalardan eng yaxshi ajratadi. Kam hujjatda uchraydigan so'zlar (fun, new) to'qroq chiqadi.
- "data" uchta hujjatda bor, shuning uchun D4 da ikki marta uchrasa ham och rangda (0.115). TF so'z ko'p uchrasa oshadi, IDF so'z ko'p hujjatda uchrasa kamayadi.

**Qanday o'qiladi (o'ng).** Embedding'larning birinchi ikki o'lchami. Yashil strelkalar bir xil vektor: man → woman siljishi king'ga ham qo'shilgan.

**Shakl va natija.**
- Ikkala yashil strelka **parallel va teng uzunlikda**. Embedding'da ma'no munosabatlari ("erkak → ayol") yo'nalish sifatida saqlanadi.
- Natija v (yulduzcha) queen'ga juda yaqin tushdi. Ma'nosi o'xshash so'zlar fazoda yonma-yon joylashadi, ma'nosi uzoq so'z (apple) esa chetda.

**Imtihon uchun.** Analogiya savolida vektorlarni koordinatama-koordinata qo'shing va ayiring, keyin har bir nomzodgacha masofa kvadratini solishtiring.

![H61 va H62](figures/f54_vK_tokenize.svg)

**Qanday o'qiladi.** Bir xil korpus, birinchi iteratsiya. Chapda BPE juftliklarning sonini, o'ngda WordPiece ularning score'ini solishtiradi. Rangli ustun birlashadigan juftlik.

**Shakl va natija.**
- BPE'da eng uzun ustun eng ko'p uchragan juftlik (a + t, 15). Chap grafikdagi tartib WordPiece'da deyarli **teskari**: BPE'da oxirgi o'rindagi s + e WordPiece'da birinchi.
- WordPiece'da bitta ustun boshqalardan ancha uzun bo'lsa, bu ikki birlik faqat birga uchraydi (s va ##e). Ko'p uchraydigan birliklar (##a: 17) qatnashgan juftliklar kichik score oladi, ular kechroq birlashadi.
- Ustunlar bir xil uzunlikda bo'lsa (0.0588 lar), juftliklar teng kuchli. Bunday holatda keyingi iteratsiyalar hisob bilan aniqlanadi.

**Imtihon uchun.** BPE uchun faqat juftlik sonini, WordPiece uchun esa uchta sonni yozing: count(ab), count(a), count(b). Har bir merge'dan keyin unit sonlarini yangilashni unutmang.

<div style="page-break-before: always"></div>

## 19. RNN va NLP (11–12-hafta, qo'shimcha ma'ruzalar)

Bu bo'lim 11.1-ma'ruza (Sequence Models: RNN, LSTM, GRU), 12-ma'ruza (NLP Intro) va 12.2-ma'ruza (Tokenization in LLMs) asosida yozilgan. Mashq masalalari 18-bo'limdagi Variant K da (H56–H63).

### 19.1 Nima uchun ketma-ketlik modellari kerak?

**G'oya.** Oddiy ("vanilla") neyron tarmoq kirishni bir martada, butunligicha oladi va hech narsani eslab qolmaydi. Lekin ko'p ma'lumotlar **ketma-ketlik**: gapdagi so'zlar, nutqdagi tovushlar, kunlik valyuta kursi, sensor o'lchovlari. Ularda tartib muhim va uzunlik har xil.

"Men bugun bozorga bordim va ___ sotib oldim" gapidagi bo'sh joyni to'ldirish uchun oldingi so'zlarni eslab qolish kerak. Odam o'qiyotganda har bir yangi so'zni oldin o'qiganlari bilan birga tushunadi. RNN (Recurrent Neural Network) ham shunday ishlaydi: u ichki **holat** (hidden state) saqlaydi va har bir yangi kirishda uni yangilaydi.

### 19.2 RNN qanday ishlaydi

Har bir vaqt qadamida bitta formula qo'llanadi:
```
hₜ = f_W(hₜ₋₁, xₜ)                 yangi holat = funksiya(eski holat, yangi kirish)
hₜ = tanh(W_h·hₜ₋₁ + W_x·xₜ)        vanilla RNN
yₜ = W_y·hₜ                         chiqish
```
Eng muhim xususiyat: **har bir qadamda bir xil funksiya va bir xil og'irliklar** (W_h, W_x, W_y) ishlatiladi. RNN'ni vaqt bo'yicha "yoyib" (unroll) chizsak, bitta yacheykaning ko'p nusxasi hosil bo'ladi, lekin ularning hammasi bitta parametrlar to'plamini bo'lishadi. Shuning uchun model hajmi kirish uzunligiga bog'liq emas.

![RNN va uning turlari](figures/f55_rnn_types.svg)

**Ishlangan misol.** Skalyar RNN: W_x = 1, W_h = 0.8, W_y = 1, h₀ = 0, kirish x = (0.5, 1, 0).
```
t = 1:  z₁ = 0.8·0     + 0.5 = 0.5      h₁ = tanh(0.5)   = 0.462
t = 2:  z₂ = 0.8·0.462 + 1   = 1.370    h₂ = tanh(1.370) = 0.879
t = 3:  z₃ = 0.8·0.879 + 0   = 0.703    h₃ = tanh(0.703) = 0.606
```
3-qadamda kirish 0, lekin h₃ = 0.606: tarmoq oldingi kirishlarni "eslab" turibdi. Kirishlar kelmay qolsa, bu xotira har qadamda W_h ga ko'payib asta-sekin so'nadi.

**Training.** Many-to-many holatda har bir qadamda yo'qotish (loss) Lₜ hisoblanadi, umumiy loss ularning yig'indisi: L = L₁ + L₂ + … + L_T. Gradient yoyilgan graf bo'ylab orqaga, vaqt bo'yicha uzatiladi (backpropagation through time). Bir xil W har qadamda ishlatilgani uchun uning gradienti barcha qadamlardagi hissalar yig'indisiga teng.

### 19.3 RNN turlari

| Tur | Kirish → chiqish | Misol |
|---|---|---|
| One-to-one | bitta → bitta | oddiy klassifikatsiya (bu RNN emas, vanilla NN) |
| One-to-many | bitta → ketma-ketlik | rasmga izoh yozish (image captioning), musiqa yaratish |
| Many-to-one | ketma-ketlik → bitta | sentiment analysis, matn klassifikatsiyasi |
| Many-to-many | ketma-ketlik → ketma-ketlik | mashina tarjimasi (uzunliklar har xil) |
| Many-to-many (sinxron) | har bir qadamga bitta chiqish | POS tagging, videoning har bir kadrini sinflash |

**One-to-many'da keyingi kirish nima?** Kirish faqat birinchi qadamda bor. Keyingi qadamlarga ma'ruzada ikki variant ko'rsatilgan: nol vektor berish yoki oldingi qadamning **chiqishini** (yₜ₋₁) kirish sifatida berish. Ikkinchisi matn yaratishda ishlatiladi: model yozgan so'z keyingi so'zni bashorat qilish uchun kirish bo'ladi.

### 19.4 Vanishing va exploding gradient

**G'oya.** RNN qancha ko'p yoyilsa, uni o'qitish shuncha qiyin. Soddalik uchun boshqa og'irliklarni hisobga olmasak, birinchi kirish x₁ oxirgi qadamga yetguncha W_h ga har qadamda ko'payadi:
```
W_h = 2,   3 qadam:     x₁·2·2·2 = x₁·2³  = 8·x₁
W_h = 2,   50 qadam:    x₁·2⁵⁰   ≈ x₁·1.13·10¹⁵       (juda katta son)
W_h = 0.5, 50 qadam:    x₁·0.5⁵⁰ ≈ x₁·8.9·10⁻¹⁶       (deyarli 0)
```
Bu katta yoki kichik son backprop'da gradientga ham kiradi:
- **Exploding gradient** (|W_h| > 1): gradient juda katta bo'ladi. W := W − α·∂J/∂W qadamlari juda katta, parametr minimum atrofida "sakrab yuradi" va yaqinlashmaydi.
- **Vanishing gradient** (|W_h| < 1): gradient nolga yaqin. Qadamlar juda kichik, uzoqdagi vaqt qadamlarining ta'siri deyarli o'rganilmaydi.

W_h ni 1 dan kichik qilib cheklash exploding'ni yo'qotadi, lekin vanishing'ni keltirib chiqaradi. Shuning uchun boshqa yechim, ya'ni gate'li arxitekturalar (LSTM, GRU) kerak bo'ldi.

![W_h ning darajalari](figures/f51_vK_gradient.svg)

**RNN afzalliklari va kamchiliklari (ma'ruzadan)**

| Afzalliklar | Kamchiliklar |
|---|---|
| Istalgan uzunlikdagi kirishni qayta ishlaydi | Hisoblash ketma-ket, shuning uchun sekin |
| Nazariy jihatdan ko'p qadam oldingi ma'lumotdan foydalana oladi | Amalda uzoq oldingi ma'lumotga erishish qiyin |
| Model hajmi kirish uzunligi bilan oshmaydi | Vanishing/exploding gradient |
| Har qadamda bir xil og'irliklar: kirishlar simmetrik qayta ishlanadi | |

> **Amaliy maslahat (ma'ruzadan tashqari):** exploding gradient'ga qarshi ko'pincha **gradient clipping** ishlatiladi: gradient normasi chegaradan oshsa, u chegaragacha kichraytiriladi. Vanishing gradient'ga qarshi asosiy yechim LSTM va GRU.

### 19.5 LSTM (Long Short-Term Memory)

**G'oya.** LSTM RNN'ga alohida **xotira yo'lagi** (cell state, cₜ) qo'shadi. Uni konveyer lentasiga o'xshatish mumkin: ma'lumot lenta bo'ylab deyarli o'zgarmasdan oqadi, uch ta "nazoratchi" (gate) esa nimani olib tashlash, nimani qo'shish va nimani tashqariga chiqarishni hal qiladi. Har bir gate 0 dan 1 gacha qiymat beradi: 1 "to'liq o'tkaz", 0 "to'liq to'xtat".

![LSTM yacheykasi](figures/f56_lstm_cell.svg)

```
fₜ = σ(W_f·[hₜ₋₁, xₜ] + b_f)      forget: eski xotiraning qancha qismi qoladi
iₜ = σ(W_i·[hₜ₋₁, xₜ] + b_i)      input: yangi ma'lumotning qancha qismi yoziladi
c̃ₜ = tanh(W_c·[hₜ₋₁, xₜ] + b_c)   yangi ma'lumot (nomzod)
oₜ = σ(W_o·[hₜ₋₁, xₜ] + b_o)      output: xotiraning qancha qismi chiqadi

cₜ = fₜ·cₜ₋₁ + iₜ·c̃ₜ                xotirani yangilash
hₜ = oₜ·tanh(cₜ)                    chiqish (yashirin holat)
```
- **Forget gate** eski holat va joriy kirishga qarab nimani unutishni hal qiladi. Masalan, matnda yangi gap boshlanib, ega o'zgarsa, eski ega haqidagi ma'lumot "unutiladi".
- **Input gate** yangi ma'lumotning qaysi qismini xotiraga yozishni hal qiladi.
- **Output gate** xotiraning qaysi qismi hozirgi chiqish uchun kerakligini hal qiladi.

**Ishlangan misol.** cₜ₋₁ = 0.6. Gate'larning kirishlari: z_f = 1, z_i = 1, z_c = 0.5, z_o = 2.
```
fₜ = σ(1) = 0.731   iₜ = σ(1) = 0.731   c̃ₜ = tanh(0.5) = 0.462   oₜ = σ(2) = 0.881
cₜ = 0.731·0.6 + 0.731·0.462 = 0.439 + 0.338 = 0.776
hₜ = 0.881·tanh(0.776) = 0.881·0.650 = 0.573
```
**Nima uchun vanishing gradient yumshaydi?** Oddiy RNN'da ma'lumot har qadamda W_h ga ko'paytiriladi va tanh dan o'tadi. LSTM'da cell holati cₜ = fₜ·cₜ₋₁ + … deyarli chiziqli yo'l bilan uzatiladi va faqat fₜ ga ko'paytiriladi. Tarmoq fₜ ≈ 1 ni o'rgansa, ma'lumot va gradient yuzlab, hatto minglab qadam davomida susaymasdan o'tadi. "Long short-term memory" nomi shundan: qisqa muddatli xotira uzoq saqlanadi.

> **Real hayotda:** LSTM'lar uzoq yillar davomida nutqni tanish (Google voice search, Siri), mashina tarjimasi (Google Translate 2016–2017), qo'lyozmani tanish va matn yaratishda asosiy model bo'lgan. Bugun ko'p NLP vazifalarida transformerlar ularning o'rnini egalladi, lekin vaqt qatorlari (masalan, elektr energiyasi iste'molini bashorat qilish) va kichik qurilmalarda LSTM hali ham keng ishlatiladi.

### 19.6 GRU (Gated Recurrent Unit)

**G'oya.** GRU (2014) LSTM'ning soddalashtirilgan varianti. Unda alohida cell holati va output gate yo'q, faqat ikkita gate bor:
```
zₜ = σ(W_z·[hₜ₋₁, xₜ])          update gate: holatning qancha qismi yangilanadi
rₜ = σ(W_r·[hₜ₋₁, xₜ])          reset gate: nomzodda eski holat qancha ishlatiladi
h̃ₜ = tanh(W·[rₜ·hₜ₋₁, xₜ])
hₜ = (1 − zₜ)·hₜ₋₁ + zₜ·h̃ₜ      eski va yangi holatning aralashmasi
```
Misol: hₜ₋₁ = 0.6, zₜ = 0.5, h̃ₜ = 0.762 bo'lsa, hₜ = 0.5·0.6 + 0.5·0.762 = 0.3 + 0.381 = 0.681. zₜ = 0 bo'lsa holat o'zgarmaydi, zₜ = 1 bo'lsa butunlay yangilanadi.

| | Vanilla RNN | LSTM | GRU |
|---|---|---|---|
| Gate'lar | yo'q | 3 (forget, input, output) | 2 (update, reset) |
| Alohida cell holati | yo'q | bor (cₜ) | yo'q |
| Og'irlik bloklari | 1 | 4 | 3 |
| Parametrlar (d = 10, n = 20) | 620 | 2480 | 1860 |
| Uzoq bog'liqliklar | yomon | yaxshi | yaxshi |

Ma'ruzaga ko'ra, GRU polifonik musiqa, nutq signallari va NLP vazifalarida LSTM'ga yaqin natija beradi, lekin parametrlari kamroq va tezroq o'qitiladi.

**Imtihon maslahati.**
- Parametrlar sonini hisoblashda bitta blok n·(n + d) + n ekanini eslang (n — yashirin holat, d — kirish o'lchami). LSTM'da 4 ta, GRU'da 3 ta blok.
- "Gate qiymati 0 yoki 1 bo'lsa nima bo'ladi?" degan savolga formulaga qo'yib javob bering: f = 0 → cₜ = iₜ·c̃ₜ (eski xotira yo'qoladi), f = 1, i = 0 → cₜ = cₜ₋₁ (xotira o'zgarmaydi).
- σ gate'lar uchun (0 dan 1 gacha "foiz"), tanh esa qiymatlar uchun (−1 dan 1 gacha) ishlatiladi.

### 19.7 NLP nima?

**G'oya.** NLP (Natural Language Processing) — kompyuterga inson tilini tushunish va unda muloqot qilishni o'rgatadigan sun'iy intellekt sohasi. Kompyuter faqat sonlar bilan ishlaydi, shuning uchun har qanday NLP tizimining birinchi vazifasi **matnni sonlarga aylantirish**.

**Asosiy vazifalar:** named entity recognition (NER: matndagi ism, joy, tashkilotlarni topish), part-of-speech tagging (POS: har bir so'zning so'z turkumi), nutqni tanish, matn yaratish (NLG), sentiment analysis, matn klassifikatsiyasi, matnni qisqartirish (summarization), tarjima.

**Uch yondashuv**

| Yondashuv | Qanday ishlaydi | Kamchiligi |
|---|---|---|
| Qoidalarga asoslangan | Oldindan yozilgan "agar … bo'lsa …" qoidalari | Faqat aniq so'rovlarga javob beradi, kengaytirib bo'lmaydi |
| Statistik NLP | So'zlarni vektorlarga aylantirib, ehtimolliklar hisoblaydi (regressiya, Markov modellari) | Belgilarni qo'lda tanlash (feature engineering) kerak |
| Deep learning NLP | Katta hajmdagi xom matndan neyron tarmoq o'zi o'rganadi | Ko'p ma'lumot va hisoblash resursi kerak |

Deep learning NLP statistik NLP'ning davomi, farqi neyron tarmoqlardan foydalanishida. Bugun asosiy yondashuv shu.

**ML/DL asosidagi NLP jarayoni**

![NLP pipeline](figures/f57_nlp_pipeline.svg)

### 19.8 Matnni tozalash va oldindan qayta ishlash

**Tokenizatsiya** — matnni bo'laklarga (token'larga) bo'lish. Bo'lak gap (sentence tokenization), so'z (word, whitespace tokenization), so'z bo'lagi (subword) yoki harf (character tokenization) bo'lishi mumkin. Zamonaviy til modellari subword tokenizatsiyadan foydalanadi (19.10).

**Stop word'larni olib tashlash.** "is", "the", "and", "of" kabi juda ko'p uchraydigan so'zlar klassifikatsiya kabi vazifalarda deyarli ma'lumot bermaydi. Ma'ruzadagi misol:
```
Kirish:  "This is an example of a sentence that has stop words."
Chiqish: "example sentence stop words"
```
**Stemming va lemmatization** — so'zni asosiy shakliga keltirish:
```
Stemming:       running → run      runner → runner    ran → ran
Lemmatization:  running → run      better → good      feet → foot
```

| | Stemming | Lemmatization |
|---|---|---|
| Usul | Qoida bo'yicha qo'shimchalarni kesadi | Lug'at va so'z ma'nosini hisobga oladi |
| Natija | Lug'atda yo'q so'z bo'lishi mumkin ("easili") | Doim haqiqiy so'z ("easily") |
| Tezlik | Tez | Sekinroq |
| "better" | better | good |

**Imtihon maslahati.** "better → good" kabi o'zgarish faqat lemmatization'da bo'ladi: buning uchun so'z ma'nosini bilish kerak. Stemming faqat so'z oxirini kesadi.

### 19.9 Matnni vektorga aylantirish

**One-hot encoding.** Lug'atdagi har bir so'zga indeks beriladi. So'z uzunligi lug'at hajmiga teng, faqat o'z indeksida 1 bo'lgan vektor bilan ifodalanadi:
```
Lug'at: [cat, dog, fish, bird]
cat → [1, 0, 0, 0]   dog → [0, 1, 0, 0]   fish → [0, 0, 1, 0]   bird → [0, 0, 0, 1]
```
Oddiy, lekin vektorlar juda siyrak (sparse) va uzun: lug'atda 100 000 so'z bo'lsa, har bir vektor 100 000 o'lchamli. Bundan tashqari, ixtiyoriy ikki so'z bir-biridan bir xil uzoqlikda: "cat" "dog" ga ham, "fish" ga ham bir xil o'xshash.

**Bag of Words (BoW).** Hujjat har bir lug'at so'zining necha marta uchrashi bilan ifodalanadi. Ma'ruzadagi misol:
```
S1: "Hi, I love NLP"          S2: "I am learning NLP now"
Lug'at:  Hi  I  love  NLP  am  learning  now
S1 =   [ 1   1   1     1   0    0         0 ]
S2 =   [ 0   1   0     1   1    1         1 ]
```
BoW so'zlar **tartibini** yo'qotadi: "dog bites man" va "man bites dog" bir xil vektor beradi.

**TF-IDF.** BoW'ni yaxshilaydi: hujjat uchun muhim, lekin korpusda kam uchraydigan so'zlarga katta og'irlik beradi.
```
TF(t, d)  = (t ning d dagi soni) / (d dagi so'zlar soni)
IDF(t)    = ln( hujjatlar soni / t uchragan hujjatlar soni )
TF-IDF    = TF · IDF
```
Ma'ruzadagi misol (2 ta hujjat, ln 2 = 0.69):
```
            TF(S1)   TF(S2)   df   IDF          TF-IDF(S1)          TF-IDF(S2)
Hi          1/4      0        1    ln 2 = 0.69  0.25·0.69 = 0.1725  0
I           1/4      1/5      2    ln 1 = 0     0                   0
love        1/4      0        1    0.69         0.1725              0
NLP         1/4      1/5      2    0            0                   0
am          0        1/5      1    0.69         0                   0.2·0.69 = 0.138
learning    0        1/5      1    0.69         0                   0.138
now         0        1/5      1    0.69         0                   0.138
```
"I" va "NLP" ikkala hujjatda bor, shuning uchun IDF = 0 va ular hujjatlarni farqlashga yordam bermaydi. Har bir hujjatni faqat o'ziga xos so'zlar ifodalaydi. TF-IDF ham so'zlar tartibini va kontekstni hisobga olmaydi.

**Word embeddings (Word2Vec, GloVe, FastText).** Har bir so'z katta korpusdan o'rganilgan **zich** (dense), qisqa (masalan, 300 o'lchamli) vektor bilan ifodalanadi. Ma'nosi o'xshash so'zlarning vektorlari yaqin joylashadi. Mashhur misol:
```
vec(King) − vec(Man) + vec(Woman) ≈ vec(Queen)
```
"King" dan "erkak" ma'nosini olib tashlab, "ayol" ma'nosini qo'shsak, "Queen" ga yaqin vektor hosil bo'ladi. Kamchiligi: embedding **statik**, har bir so'zga bitta vektor. "bank" (daryo qirg'og'i va moliya muassasasi) ikkala ma'noda ham bir xil vektor oladi (polisemiya).

**Kontekstli embedding'lar (BERT, GPT, RoBERTa, T5).** Transformer modellar **attention** mexanizmi yordamida har bir so'zning vektorini gapdagi boshqa so'zlarga qarab hisoblaydi. "river bank" va "bank account" dagi "bank" har xil vektor oladi. Natijalari eng yaxshi, lekin hisoblash narxi yuqori va o'qitish uchun katta resurs kerak.

| Usul | Vektor | Ma'no o'xshashligi | Tartib/kontekst |
|---|---|---|---|
| One-hot | siyrak, lug'at o'lchamida | yo'q | yo'q |
| BoW, TF-IDF | siyrak, lug'at o'lchamida | yo'q | yo'q |
| Word2Vec, GloVe | zich, ~300 | bor | yo'q (statik) |
| BERT, GPT | zich, kontekstga bog'liq | bor | bor |

> **Real hayotda:** TF-IDF qidiruv tizimlarining klassik asosi: so'rovdagi so'zlar hujjatda qanchalik "o'ziga xos" ekaniga qarab natijalar tartiblanadi. Spam filtrlari va oddiy matn klassifikatorlari hali ham BoW/TF-IDF bilan yaxshi ishlaydi. Embedding'lar esa tavsiya tizimlari, semantik qidiruv ("ma'nosi bo'yicha qidirish") va chatbot'larning asosida.

### 19.10 Til modellarida tokenizatsiya

**Tokenizer qayerda turadi?** Xom matn → tokenizer → token ID'lar → embedding matritsasi (V × d) → transformer → keyingi tokenning ehtimolliklari (V ta). Uchta narsa tokenizerga bog'liq:
- **Lug'at hajmi V**: embedding va chiqish qatlamlari V × d parametrga ega.
- **Ketma-ketlik uzunligi n**: attention narxi n² ga proporsional, shuning uchun token kam bo'lsa matn arzonroq va kontekst uzunroq.
- **Qamrov**: har qanday kirish ma'lum tokenlarga bo'linishi kerak, aks holda [UNK] paydo bo'ladi va ma'lumot yo'qoladi.

![Tokenizatsiya darajalari](figures/f58_token_levels.svg)

| | Harflar | So'zlar | Subword |
|---|---|---|---|
| Lug'at | juda kichik (yuzlab) | juda katta (millionlab) | 32K–256K |
| Ketma-ketlik | juda uzun | qisqa | o'rtacha |
| Noma'lum so'z | yo'q | [UNK] | yo'q (bayt yoki harf asosida) |
| Bo'lakning ma'nosi | deyarli yo'q | bor, lekin run/runs/running bog'lanmaydi | ko'p uchraydigan so'zlar butun, kamyoblar bo'laklarga |

Ma'ruzada barcha usullar bitta kichik korpusda ko'rsatilgan:
```
hugs pugs news pugs nut hugs pugs pug nut pugs hugs news pugs nut hugs pugs
So'zlar: pugs ×6   hugs ×4   nut ×3   news ×2   pug ×1        (16 ta so'z)
```

**Byte-level BPE (GPT-2/3/4, RoBERTa, Llama 3).** Boshlang'ich lug'at 256 ta bayt. Har qadamda eng ko'p uchragan qo'shni juftlik bitta yangi tokenga birlashtiriladi. Juftlik so'z necha marta uchrasa, shuncha marta sanaladi. So'z oldidagi probel Ġ belgisi bilan saqlanadi, shuning uchun gap boshidagi "hugs" (×1) va "Ġhugs" (×3) har xil turlar.
```
1. u + g    → ug      11 marta (Ġpugs 6 + Ġhugs 3 + hugs 1 + Ġpug 1)
2. ug + s   → ugs     10 marta (Ġpug da s yo'q)
3. Ġ + p    → Ġp       7 marta (p + ugs atigi 6)
4. Ġp + ugs → Ġpugs    6 marta (eng ko'p uchraydigan so'z bitta tokenga aylandi)
```
Yangi matn **merge'larni o'rganilgan tartibda** qo'llab kodlanadi: " pug" → Ġ p u g → (1) Ġ p ug → (3) Ġp ug. Byte-level BPE hech qachon [UNK] bermaydi: "café" dagi é ikki baytga (C3 A9) bo'linadi. Lekin training'da kam uchragan yozuvdagi matnlar (masalan, o'zbek tilidagi maxsus tutuq belgisi) ko'p bayt bo'laklariga bo'linadi va uzunroq, qimmatroq bo'ladi.

**WordPiece (BERT, DistilBERT, ELECTRA).** Eng ko'p uchraydigan juftlik emas, **score** eng katta juftlik birlashadi:
```
score(a, b) = count(ab) / (count(a)·count(b))
```
Bu qismlar bir-biridan qanchalik "ajralmas" ekanini o'lchaydi (PMI ga o'xshash). So'z ichidagi bo'laklar ## bilan belgilanadi: pugs → p ##u ##g ##s. Ma'ruzadagi korpusda:
```
1. ##e + ##w → ##ew    2/(2·2)   = 0.5      (BPE'dagi ##u + ##g: 11/(14·11) = 0.071)
2. n + ##ew  → new     2/(5·2)   = 0.2
3. new + ##s → news    2/(2·12)  = 0.0833   (##g + ##s: 10/(11·12) = 0.0758)
4. ##g + ##s → ##gs    10/(11·10) = 0.0909  (news ikkita s ni "olib ketdi": 12 → 10)
```
BPE va WordPiece'ning birinchi to'rtta merge'i butunlay boshqa: BPE ug, ugs, Ġp, Ġpugs ni, WordPiece ##ew, new, news, ##gs ni tanladi. BPE sonni, WordPiece qismlarning bog'liqligini baholaydi.

Kodlashda WordPiece **longest-match-first** usulidan foydalanadi: so'zning boshidan lug'atdagi eng uzun bo'lak olinadi, keyin qolgan qismi uchun takrorlanadi:
```
hugs → h ##u ##gs      newt → new ##t      nuts → n ##u ##t ##s      bug → [UNK]
```
Bitta noma'lum harf ("b") butun so'zni [UNK] ga aylantiradi.

**Unigram LM (T5, ALBERT, XLNet).** Teskari yo'nalish: katta boshlang'ich lug'atdan boshlab, korpusni tushuntirish uchun **eng kam kerak** tokenlar olib tashlanadi. Har bir token ehtimolligi p(t) = freq(t)/Σ freq. So'zning eng yaxshi bo'linishi Viterbi algoritmi bilan topiladi, korpus loss'i L = Σ freq(w)·(−log P(x*(w))). Har bir token uchun "olib tashlansa L qanchaga oshadi" hisoblanadi va eng kam oshiradiganlar o'chiriladi. Ma'ruzadagi misolda 16 tokendan 11 tasi qoldi va model "pug", "hug" o'zaklarini saqlab, "s" qo'shimchasini ajratdi: pugs → pug | s.

**SentencePiece (Llama 2, Mistral, T5, Gemma).** Bu alohida algoritm emas, ichida BPE yoki Unigram ishlatadigan **toolkit**:
- Xom matn bilan ishlaydi, probel bo'yicha oldindan bo'lmaydi. Shuning uchun xitoy, yapon, tay kabi probelsiz tillarda ham ishlaydi.
- Probel ▁ belgisi bilan saqlanadi va har bir so'z, birinchisi ham, ▁ oladi. Dekodlash yo'qotishsiz: bo'laklarni birlashtirib ▁ ni probelga almashtirsa, asl matn qaytadi.
- Noma'lum belgilar [UNK] o'rniga UTF-8 bayt tokenlariga bo'linadi (byte fallback).

| Usul | Yo'nalish | Tanlash mezoni | Chegara belgisi | Modellar |
|---|---|---|---|---|
| Byte-level BPE | pastdan yuqoriga: birlashtirish | eng ko'p uchragan juftlik | Ġ = oldidagi probel | GPT-2/3/4, RoBERTa, Llama 3 |
| WordPiece | pastdan yuqoriga: birlashtirish | count(ab)/(count(a)·count(b)) | ## = so'z ichi | BERT, ELECTRA |
| Unigram LM | yuqoridan pastga: kesish | loss eng kam oshadigan token | ▁ (SentencePiece orqali) | T5, ALBERT, XLNet |
| SentencePiece | toolkit (BPE yoki Unigram) | model_type ga bog'liq | ▁ = probel | Llama 2, Mistral, Gemma |

> **Real hayotda:** ChatGPT kabi xizmatlarda narx va kontekst chegarasi token'larda o'lchanadi. Inglizcha matnda bitta so'z o'rtacha 1–1.5 token bo'ladi. Training ma'lumotida kam uchragan tillarda (o'zbek tili ham shular qatorida) xuddi shu matn ko'proq tokenga bo'linadi: u qimmatroq turadi va kontekstga kamroq sig'adi. Shuning uchun yangi til uchun model qurishda tokenizer va lug'at hajmini to'g'ri tanlash muhim.

### 19.11 Formulalar va imtihon maslahatlari

```
RNN:          hₜ = tanh(W_h·hₜ₋₁ + W_x·xₜ),   yₜ = W_y·hₜ,   L = Σ Lₜ
Gradient:     ~ W_hᴺ:  |W_h| > 1 → exploding,  |W_h| < 1 → vanishing
LSTM:         cₜ = fₜ·cₜ₋₁ + iₜ·c̃ₜ,   hₜ = oₜ·tanh(cₜ)
GRU:          hₜ = (1 − zₜ)·hₜ₋₁ + zₜ·h̃ₜ
Parametrlar:  blok = n·(n + d) + n;   RNN 1, GRU 3, LSTM 4 blok
TF:           count(t, d) / |d|
IDF:          ln(N / df(t))        hamma hujjatda bor → 0
BPE:          eng katta count(ab)
WordPiece:    eng katta count(ab) / (count(a)·count(b))
```
- TF-IDF masalasida avval df ni (so'z **nechta hujjatda** uchraganini) topib oling. Bitta hujjatda necha marta uchragani TF uchun kerak, IDF uchun emas.
- BPE'da har bir merge'dan keyin juftliklarni **qaytadan** sanang: yangi token eski juftliklarni "yutib yuboradi".
- WordPiece'da merge'dan keyin unit sonlari ham o'zgaradi (ma'ruzada ##s 12 dan 10 ga tushgan). Score'ni yangi sonlar bilan hisoblang.
- Kodlashda BPE merge'larni **o'rganilgan tartibda** qo'llaydi, WordPiece esa lug'atdan eng uzun bo'lakni qidiradi.

<div style="page-break-before: always"></div>

### 19.12 Mashq masalalar

19-bo'lim mavzulari bo'yicha 12 ta masala: R seriyasi RNN, LSTM va GRU haqida, N seriyasi NLP va tokenizatsiya haqida. Raqamlar Variant K (H56–H63) dagidan boshqa. Avval o'zingiz yeching, keyin 19.13 dagi javob bilan solishtiring. Barcha javoblar kompyuterda tekshirilgan, natijalarni 3 xonagacha yaxlitlang.

### R1. Many-to-one RNN
Sentiment klassifikatori: hₜ = tanh(w_h·hₜ₋₁ + w_x·xₜ), oxirgi qadamda ŷ = σ(w_y·h_T). Parametrlar: w_x = 0.5, w_h = 1, w_y = 2, h₀ = 0. Kirish x = (1, 1, −1).
```
tanh(0.5) = 0.462   tanh(0.962) = 0.745   tanh(0.245) = 0.240   σ(0.48) = 0.618
```
- (a) h₁, h₂, h₃ ni toping.
- (b) ŷ ni toping. ŷ > 0.5 bo'lsa sharh "ijobiy" deb belgilanadi. Natija qanday?
- (c) Nima uchun bu many-to-one RNN? Many-to-many bo'lishi uchun nima o'zgarishi kerak?
- (d) Haqiqiy model: so'z vektori d = 50, yashirin holat n = 100, chiqishda 2 ta sinf. W_x, W_h, b, W_y, b_y ning o'lchamlari va jami parametrlar soni qancha?

### R2. Gradient qachon "yo'qoladi" yoki "portlaydi"?
Soddalashtirilgan modelda gradient w_hᴺ ga proporsional.
Yordam: ln 0.01 = −4.605, ln 0.9 = −0.105, ln 100 = 4.605, ln 1.1 = 0.0953.
- (a) w_h = 0.9 bo'lsa, eng kamida nechta qadamda gradient boshlang'ich qiymatining 1% idan kichik bo'ladi?
- (b) w_h = 1.1 bo'lsa, eng kamida nechta qadamda gradient 100 martadan ko'proq kattalashadi?
- (c) w_h ning 0.9 dan 1.1 ga atigi 0.2 ga o'zgarishi nima uchun natijani butunlay o'zgartiradi?
- (d) Gradient clipping: gradient vektori g = (6, 8), chegara 5. Clipping'dan keyin g qanday bo'ladi? (Qoida: ‖g‖ > chegara bo'lsa, g ← g·chegara/‖g‖.)

### R3. LSTM ikki qadam
Gate qiymatlari to'g'ridan-to'g'ri berilgan, c₀ = 0.
```
           fₜ     iₜ     c̃ₜ      oₜ
t = 1      0.9    0.8    0.5     0.7
t = 2      0.9    0.1   −0.6     0.9

tanh(0.4) = 0.380   tanh(0.3) = 0.291
```
- (a) c₁, h₁, c₂, h₂ ni toping.
- (b) 2-qadamda yangi ma'lumot (c̃ = −0.6) manfiy, lekin c₂ musbat qoldi. Nima uchun?
- (c) Gate'lar qanday qiymat olsa, cₜ = cₜ₋₁ bo'ladi (xotira o'zgarmaydi)? Qanday qiymatda xotira to'liq yangilanadi?
- (d) Nima uchun gate'lar uchun σ, c̃ uchun esa tanh ishlatiladi?

### R4. GRU
- (a) hₜ₋₁ = 0.4, h̃ₜ = −0.5. zₜ = 0.2 va zₜ = 0.9 bo'lganda hₜ ni toping. Qaysi holatda tarmoq eski holatni ko'proq saqladi?
- (b) Kirish d = 8, yashirin holat n = 16. RNN, GRU va LSTM'ning parametrlar sonini toping.
- (c) GRU'da LSTM'dagi qaysi qismlar yo'q?

### R5. Qaysi RNN turi?
Har bir masala uchun RNN turini (one-to-one, one-to-many, many-to-one, many-to-many) va kirish/chiqishni yozing:
- (a) Nutqni matnga aylantirish (speech recognition).
- (b) Oxirgi 30 kunlik kurs bo'yicha ertangi valyuta kursini bashorat qilish.
- (c) Janr nomidan musiqa yaratish.
- (d) Videoni "sport" yoki "yangiliklar" deb sinflash.
- (e) Matndagi har bir so'z uchun "shaxs ismi / joy / boshqa" teglarini qo'yish (NER).

### N1. Matnni tozalash
Gap: "The students are studying big data, and the cloud is helping them."
Stop word ro'yxati: {the, are, and, is, them}.
Stemming qoidalari (tartib bilan, birinchi mos kelgani qo'llanadi): -ies → -i, -ing → (o'chiriladi), -s → (o'chiriladi).
- (a) Kichik harfga o'tkazib, tinish belgilarini olib tashlang va so'zlarga ajrating. Nechta token?
- (b) Stop word'larni olib tashlang. Nechta token qoldi?
- (c) Qolgan so'zlarga stemming qo'llang.
- (d) Shu qoidalar bilan "studies", "geese", "was" so'zlarining stem'ini toping. Lemmatization ular uchun nima beradi?
- (e) Stemming qachon xato natija beradi? Qaysi vazifada lemmatization afzal?

### N2. Bag of Words va o'xshashlik
```
S1: i like big data
S2: i like data science
S3: big big data
```
Ikki vektorning cosine o'xshashligi: cos(A, B) = (A·B)/(‖A‖·‖B‖) (bu formula ma'ruzada yo'q, lekin BoW vektorlarini solishtirishda eng ko'p ishlatiladi). Yordam: √5 = 2.236.
- (a) Lug'at va BoW vektorlarini yozing.
- (b) cos(S1, S2), cos(S1, S3), cos(S2, S3) ni toping.
- (c) Qaysi juftlik eng o'xshash? S3 da "big" ikki marta uchragani natijaga qanday ta'sir qildi?
- (d) "i like big data" va "data big like i" ning BoW vektorlari va cosine o'xshashligi qanday? Bu nimani ko'rsatadi?

### N3. TF-IDF
```
D1: cloud stores big data
D2: big data needs big cloud
D3: spark reads data fast
```
TF = son/(hujjatdagi so'zlar soni), IDF = ln(N/df). Yordam: ln 3 = 1.099, ln 1.5 = 0.405.
- (a) Har bir so'zning df va IDF qiymatini toping.
- (b) Har bir hujjatning TF-IDF qiymatlarini toping (faqat nolga teng bo'lmaganlarini).
- (c) Har bir hujjatni eng yaxshi ifodalaydigan so'z(lar) qaysi?
- (d) "data" uchun TF-IDF nima uchun hamma joyda 0? D2 da "big" ikki marta uchrasa ham uning TF-IDF qiymati "needs" nikidan kichik. Nima uchun?

### N4. Embedding analogiyasi
2 o'lchamli embedding'lar (1-koordinata taxminan "mamlakat joylashuvi", 2-koordinata "poytaxtlik"):
```
France (0.8, 0.1)    Paris  (0.8, 0.9)    Italy  (0.2, 0.1)
Rome   (0.25, 0.85)  Milan  (0.3, 0.6)    Berlin (0.5, 0.9)
```
- (a) v = Paris − France + Italy ni toping.
- (b) v dan Rome, Milan, Berlin va Italy gacha masofa kvadratini hisoblang. "France uchun Paris qanday bo'lsa, Italy uchun ___ shunday" savoliga javob nima?
- (c) Paris − France vektori nimani ifodalaydi?

### N5. BPE
Korpus (15 ta so'z): run ×4, runs ×3, fun ×5, sun ×2, suns ×1.
- (a) Boshlang'ich lug'at va harflar soni.
- (b) 3 ta merge bajaring: har iteratsiyada juftliklar soni va tanlangan juftlik.
- (c) 3 ta merge'dan keyingi korpus qanday?
- (d) "runs", "sun", "funs", "gun" so'zlarini tokenlarga ajrating.
- (e) 4-iteratsiyada qanday muammo paydo bo'ladi?

### N6. WordPiece
Korpus N5 dagi.
- (a) WordPiece boshlang'ich bo'linishi va birliklar soni (r, f, s, ##u, ##n, ##s).
- (b) r + ##u, ##u + ##n, ##n + ##s juftliklarining score'ini toping. Nima qiziq?
- (c) Lug'at: r f s ##u ##n ##s ##un run fun. Longest-match-first bilan "runs", "fun", "suns", "funny", "gun" ni tokenlarga ajrating.

### N7. True/False
- a. Unigram LM katta lug'atdan boshlab tokenlarni olib tashlaydi.
- b. SentencePiece faqat probel bilan ajratilgan tillarda ishlaydi.
- c. Byte-level BPE'da lug'atda yo'q harf [UNK] ga aylanadi.
- d. WordPiece'da ## belgisi so'z ichidagi bo'lakni bildiradi.
- e. Lug'at hajmi oshsa, odatda bir xil matn kamroq tokenga bo'linadi.
- f. Attention narxi token soniga chiziqli bog'liq.
- g. BPE kodlashda merge'larni ixtiyoriy tartibda qo'llash mumkin.
- h. Word2Vec'da "bank" so'zi har bir gapda boshqa vektor oladi.

<div style="page-break-before: always"></div>

### 19.13 Mashq masalalar javoblari

### R1 javobi
**(a)**
```
t = 1:  z₁ = 1·0     + 0.5·1    = 0.5      h₁ = tanh(0.5)   = 0.462
t = 2:  z₂ = 1·0.462 + 0.5·1    = 0.962    h₂ = tanh(0.962) = 0.745
t = 3:  z₃ = 1·0.745 + 0.5·(−1) = 0.245    h₃ = tanh(0.245) = 0.240
```
**(b)** ŷ = σ(2·0.240) = σ(0.48) = **0.618** > 0.5 → **ijobiy**. Oxirgi so'z salbiy (x₃ = −1) bo'lsa ham, oldingi ikkita ijobiy so'z h ga "yozilgan" va qaror butun matnga qarab qabul qilindi.

**(c)** Kirish ketma-ketlik (3 ta so'z), chiqish esa bitta, faqat oxirgi qadamda. Many-to-many bo'lishi uchun har bir qadamda yₜ = σ(w_y·hₜ) chiqishi kerak (masalan, har bir so'zning sentimenti).

**(d)**
```
W_x: 100 × 50  = 5 000      W_h: 100 × 100 = 10 000     b: 100
W_y: 2 × 100   = 200        b_y: 2
Jami: 5 000 + 10 000 + 100 + 200 + 2 = 15 302
```
Bu son matn uzunligiga bog'liq emas: 10 so'zli va 1000 so'zli sharh uchun bir xil.

### R2 javobi
**(a)** 0.9ᴺ < 0.01 → N > ln 0.01 / ln 0.9 = −4.605/(−0.105) = 43.9 → **N = 44**. (Aniq hisob: 0.9⁴³ = 0.0108, 0.9⁴⁴ = 0.0097.)

**(b)** 1.1ᴺ > 100 → N > ln 100 / ln 1.1 = 4.605/0.0953 = 48.3 → **N = 49**. (1.1⁴⁸ = 97.0, 1.1⁴⁹ = 106.7.)

**(c)** Ta'sir N-darajaga ko'tariladi. Ko'paytuvchi 1 dan biroz kichik bo'lsa, ko'p marta ko'paytirish nolga, biroz katta bo'lsa cheksizlikka olib keladi. Shuning uchun 50 qadamli RNN'da w_h ni "to'g'ri" tanlash deyarli mumkin emas. Bu LSTM/GRU kerakligining asosiy sababi.

**(d)** ‖g‖ = √(36 + 64) = 10 > 5 → g ← (6, 8)·5/10 = **(3, 4)**. Yo'nalish saqlanadi, faqat uzunlik 5 ga qisqaradi. Shuning uchun clipping exploding gradient'ga yordam beradi, lekin vanishing gradient'ni hal qilmaydi.

### R3 javobi
**(a)**
```
t = 1:  c₁ = 0.9·0   + 0.8·0.5    = 0.4
        h₁ = 0.7·tanh(0.4) = 0.7·0.380 = 0.266
t = 2:  c₂ = 0.9·0.4 + 0.1·(−0.6) = 0.36 − 0.06 = 0.300
        h₂ = 0.9·tanh(0.3) = 0.9·0.291 = 0.262
```
**(b)** Input gate juda kichik (i = 0.1): yangi ma'lumotning atigi 10% i yozildi (−0.06). Forget gate esa katta (f = 0.9): eski xotiraning 90% i saqlandi (0.36). LSTM "bu yangi ma'lumot muhim emas" deb, eski xotirani saqlab qoldi.

**(c)** f = 1, i = 0 → cₜ = cₜ₋₁ (xotira o'zgarmaydi). f = 0, i = 1 → cₜ = c̃ₜ (eski xotira to'liq unutiladi, yangisi yoziladi).

**(d)** σ 0 dan 1 gacha qiymat beradi: bu "qancha foizini o'tkazish" degani, gate uchun aynan shu kerak. tanh esa −1 dan 1 gacha qiymat beradi: yangi ma'lumot xotirani oshirishi ham, kamaytirishi ham mumkin.

### R4 javobi
**(a)** hₜ = (1 − zₜ)·hₜ₋₁ + zₜ·h̃ₜ:
```
zₜ = 0.2:  hₜ = 0.8·0.4 + 0.2·(−0.5) = 0.32 − 0.10 = 0.22
zₜ = 0.9:  hₜ = 0.1·0.4 + 0.9·(−0.5) = 0.04 − 0.45 = −0.41
```
zₜ = 0.2 da holat eskisiga (0.4) yaqin qoldi. zₜ = 0.9 da u yangi nomzodga (−0.5) yaqinlashdi. Update gate LSTM'dagi forget va input gate'larining vazifasini bittada bajaradi: (1 − z) "saqlash", z "yozish".

**(b)** Bitta blok: 16·(16 + 8) + 16 = 400.
```
RNN:  400      GRU:  3 × 400 = 1200      LSTM: 4 × 400 = 1600
```
**(c)** Alohida cell holati (cₜ) va output gate. GRU'da yashirin holat hₜ ham xotira, ham chiqish vazifasini bajaradi.

### R5 javobi
```
(a) Nutq → matn         many-to-many   tovush kadrlari → so'zlar (uzunlik har xil)
(b) Valyuta kursi       many-to-one    30 kunlik qiymat → ertangi bitta qiymat
(c) Musiqa yaratish     one-to-many    janr → notalar ketma-ketligi
(d) Videoni sinflash    many-to-one    kadrlar → bitta sinf
(e) NER                 many-to-many   har bir so'z → bitta teg (sinxron)
```
(c) da odatda har bir yaratilgan nota keyingi qadamga kirish sifatida beriladi (19.3).

### N1 javobi
**(a)** the, students, are, studying, big, data, and, the, cloud, is, helping, them → **12 ta token**.

**(b)** students, studying, big, data, cloud, helping → **6 ta**. Gap ma'nosi deyarli saqlandi.

**(c)** students → student (-s), studying → study (-ing), helping → help (-ing). big, data, cloud o'zgarmaydi.
Natija: **student, study, big, data, cloud, help**.

**(d)**
```
            Stemming                   Lemmatization
studies     studi    (-ies → -i)       study
geese       geese    (qoida yo'q)      goose
was         wa       (-s o'chdi!)      be
```
**(e)** Stemming faqat so'z oxirini ko'radi, shuning uchun "wa" kabi lug'atda yo'q so'z beradi va noto'g'ri shakllarni (geese, was) bog'lay olmaydi. Lemmatization ma'no muhim bo'lgan vazifalarda afzal: savol-javob tizimlari, chatbot'lar, tarjima. Qidiruv tizimlarida esa ko'pincha tez ishlaydigan stemming yetarli.

### N2 javobi
**(a)** Lug'at: [i, like, big, data, science].
```
S1 = [1, 1, 1, 1, 0]     ‖S1‖ = √4 = 2
S2 = [1, 1, 0, 1, 1]     ‖S2‖ = √4 = 2
S3 = [0, 0, 2, 1, 0]     ‖S3‖ = √5 = 2.236
```
**(b)**
```
cos(S1, S2) = (1 + 1 + 0 + 1 + 0)/(2·2)     = 3/4     = 0.75
cos(S1, S3) = (0 + 0 + 2 + 1 + 0)/(2·2.236) = 3/4.472 = 0.671
cos(S2, S3) = (0 + 0 + 0 + 1 + 0)/(2·2.236) = 1/4.472 = 0.224
```
**(c)** S1 va S2 eng o'xshash (3 ta umumiy so'z). S1 va S3 da ham skalyar ko'paytma 3, lekin "big" ikki marta uchragani uchun S3 vektori uzunroq va cosine kichikroq bo'ldi. Takrorlangan so'z vektorni o'z yo'nalishiga "tortadi".

**(d)** Ikkalasi ham [1, 1, 1, 1, 0], cosine = 1. BoW so'zlar tartibini butunlay yo'qotadi: grammatik jihatdan noto'g'ri gap ham asl gap bilan "bir xil".

### N3 javobi
**(a)** N = 3:
```
data                               df = 3   IDF = ln 1   = 0
cloud, big                         df = 2   IDF = ln 1.5 = 0.405
stores, needs, spark, reads, fast  df = 1   IDF = ln 3   = 1.099
```
**(b)**
```
D1 (4 so'z):  cloud 1/4·0.405 = 0.101   stores 1/4·1.099 = 0.275   big 0.101
D2 (5 so'z):  big 2/5·0.405 = 0.162     cloud 1/5·0.405 = 0.081
              needs 1/5·1.099 = 0.220
D3 (4 so'z):  spark 0.275   reads 0.275   fast 0.275
```
**(c)** D1 → **stores**, D2 → **needs**, D3 → **spark, reads, fast** (teng). Bu so'zlarning har biri faqat bitta hujjatda uchraydi.

**(d)** "data" uchala hujjatda bor: IDF = ln(3/3) = 0. U hujjatlarni bir-biridan ajratishga yordam bermaydi. D2 da "big" ning TF'i katta (2/5), lekin IDF'i kichik (0.405), chunki u ikki hujjatda bor. "needs" ning TF'i kichik (1/5), lekin IDF'i katta (1.099). Natijada 0.162 < 0.220: **noyoblik** takrorlanishdan muhimroq bo'lib chiqdi.

### N4 javobi
**(a)** v = (0.8 − 0.8 + 0.2, 0.9 − 0.1 + 0.1) = **(0.2, 0.9)**

**(b)**
```
Rome:    (0.05)² + (0.05)² = 0.005
Berlin:  (0.3)²  + 0²      = 0.09
Milan:   (0.1)²  + (0.3)²  = 0.10
Italy:   0²      + (0.8)²  = 0.64
```
Javob: **Rome**. Milan Italy'ning shahri bo'lsa ham, poytaxt emas: uning 2-koordinatasi kichikroq. Berlin poytaxt, lekin boshqa mamlakatda: 1-koordinatasi uzoq.

**(c)** Paris − France = (0, 0.8): "mamlakatdan uning poytaxtiga o'tish" yo'nalishi. Uni istalgan mamlakat vektoriga qo'shsak, o'sha mamlakat poytaxtiga yaqin nuqta hosil bo'ladi.

### N5 javobi
**(a)** Lug'at {r, u, n, s, f}.
```
u: 15   n: 15   r: 7   s: 7   f: 5
```
s ni sanashda ehtiyot bo'ling: "suns" da ikkita s bor. s = runs 3 + sun 2 + suns 2 = **7**.
**(b)**
```
1-iteratsiya:  u+n = 15   r+u = 7   f+u = 5   s+u = 3   n+s = 4      → u + n → un
2-iteratsiya:  r+un = 7   f+un = 5  un+s = 4  s+un = 3             → r + un → run
3-iteratsiya:  f+un = 5   run+s = 3 s+un = 3  un+s = 1             → f + un → fun
```
**(c)** run ×4, run|s ×3, fun ×5, s|un ×2, s|un|s ×1.

**(d)** Merge'lar tartib bilan qo'llanadi (1. u n → un, 2. r un → run, 3. f un → fun):
```
runs:  r u n s → r un s → run s          →  run | s
sun:   s u n   → s un                    →  s | un
funs:  f u n s → f un s → fun s          →  fun | s
gun:   g u n   → g un                    →  g | un
```
"funs" va "gun" korpusda yo'q edi, lekin ular ham ma'lum bo'laklardan yig'ildi.

**(e)** 4-iteratsiyada run + s va s + un ikkalasi ham 3 marta uchraydi: **durang** (tie). Real tokenizerlarda bunday holat oldindan belgilangan qoida bilan hal qilinadi (masalan, birinchi uchragan juftlik). Imtihonda durang bo'lsa, buni albatta yozing.

### N6 javobi
**(a)**
```
run  → r ##u ##n        ×4         r: 7    f: 5    s: 3
runs → r ##u ##n ##s    ×3         ##u: 15  ##n: 15  ##s: 4
fun  → f ##u ##n        ×5
sun  → s ##u ##n        ×2
suns → s ##u ##n ##s    ×1
```
BPE'dan farqi: so'z boshidagi s (sun, suns: 3) va so'z ichidagi ##s (runs, suns: 4) alohida birliklar.

**(b)**
```
r + ##u     7/(7·15)   = 0.0667
##u + ##n   15/(15·15) = 0.0667
##n + ##s   4/(15·4)   = 0.0667
```
Hammasi teng (1/15)! Har bir juftlikda bir qism doim ikkinchisi bilan birga keladi: r doim ##u dan oldin, ##s doim ##n dan keyin. Bunday holda score = 1/(ko'proq uchraydigan qismning soni). BPE esa u + n ni (15) aniq birinchi tanlagan edi. WordPiece "qaysi juftlik eng ko'p" emas, "qaysi qismlar bir-biriga eng bog'liq" deb so'raydi.

**(c)**
```
runs:   runs ✗ run ✓     ##s ✓                    →  run ##s
fun:    fun ✓                                      →  fun
suns:   suns ✗ sun ✗ su ✗ s ✓    ##uns ✗ ##un ✓    ##s ✓   →  s ##un ##s
funny:  fun ✓    ##ny ✗ ##n ✓    ##y ✗              →  [UNK]
gun:    g lug'atda yo'q                            →  [UNK]
```
"funny" da bitta noma'lum bo'lak (##y) butun so'zni [UNK] ga aylantirdi.

### N7 javobi
| | Javob | Izoh |
|---|---|---|
| a | **T** | Unigram yuqoridan pastga ishlaydi: loss eng kam oshadigan tokenlar o'chiriladi. |
| b | **F** | Aksincha: SentencePiece probelni oddiy belgi (▁) deb ko'radi, xitoy va yapon tillarida ham ishlaydi. |
| c | **F** | Boshlang'ich lug'at 256 ta bayt, har qanday belgi baytlarga bo'linadi: [UNK] yo'q. |
| d | **T** | "pugs → p ##u ##g ##s": ## so'z boshida emasligini bildiradi. |
| e | **T** | Ko'proq so'z va bo'laklar butun token bo'ladi, shuning uchun ketma-ketlik qisqaradi. |
| f | **F** | Attention narxi n² ga proporsional (19.10). |
| g | **F** | Merge'lar o'rganilgan tartibda qo'llanadi, aks holda boshqa natija chiqishi mumkin. |
| h | **F** | Word2Vec statik: har bir so'zga bitta vektor. Kontekstga qarab o'zgaradigani BERT, GPT. |
