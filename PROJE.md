# Ring of the Middle Earth

## İçindekiler
- [1. Özet](#1-özet)
- [2. Problem ve amaç](#2-problem-ve-amaç)
- [3. Kapsam](#3-kapsam)
- [4. Mimari](#4-mimari)
  - [4.1 Genel yapı](#41-genel-yapı)
  - [4.2 İstemci](#42-istemci)
  - [4.3 Oyun sunucusu](#43-oyun-sunucusu)
  - [4.4 Emir doğrulayıcı](#44-emir-doğrulayıcı)
  - [4.5 Rota risk zenginleştirici](#45-rota-risk-zenginleştirici)
  - [4.6 Olay günlüğü](#46-olay-günlüğü)
  - [4.7 Sunucu bellek önbelliği](#47-sunucu-bellek-önbelliği)
- [5. Temel akışlar](#5-temel-akışlar)
  - [5.1 Emir verme ve turu ilerletme](#51-emir-verme-ve-turu-ilerletme)
  - [5.2 Ring Bearer konumunun gizlenmesi](#52-ring-bearer-konumunun-gizlenmesi)
  - [5.3 Oyunu başlatma](#53-oyunu-başlatma)
- [6. Teknoloji](#6-teknoloji)
- [7. Önemli tasarım kararları](#7-önemli-tasarım-kararları)
- [8. Terimler](#8-terimler)

## 1. Özet
- İki oyuncunun tarayıcıdan birbirine karşı oynadığı, sıra tabanlı bir strateji oyunudur.
- Light Side bir Ring Bearer'ı (yüzüğü taşıyan birim) yok etme bölgesine ulaştırmaya, Dark Side onu yakalamaya çalışır; iki taraf haritayı aynı bilgiyle görmez.
- Oyun durumu bir mesaj kuyruğu kümesinde tutulur; üç özdeş sunucu örneği ve iki akış işleme uygulaması bu durumun üzerinde çalışır.

## 2. Problem ve amaç
- Oyun, iki tarafın farklı bilgiyle oynadığı bir sistemdir: Dark Side Ring Bearer'ın gerçek konumunu hiçbir yoldan öğrenmemelidir.
- Oyun durumunun tek bir sunucu sürecinin belleğine bağlı kalmaması gerekir; sunucu örnekleri birbirinin yerine geçebilmelidir.
- Amaç, oyun kurallarını ve bilgi gizliliğini koruyarak oyun durumunu mesaj kuyruğunda tutan, birbirinin yerine geçebilen sunucu örnekleriyle çalışan dağıtık bir oyun sistemi kurmaktır.

## 3. Kapsam
- Oyun 22 bölgeden oluşan bir harita üzerinde, her tarafta 7 birimle (toplam 14) oynanır; harita, yollar ve birim özellikleri yapılandırma dosyalarından okunur.
- Her yolun bir geçiş maliyeti (kaç tur sürdüğü) ve bir durumu vardır: açık, tehdit altında, engelli ya da geçici olarak açık.
- Oyuncular on emir türü verebilir: rota atama, rota yönlendirme, yüzüğü yok etme, Maia yeteneği, yol engelleme, yol arama, bölgeye saldırma, bölgeyi destekleme, bölgeyi tahkim etme ve Nazgul konuşlandırma.
- Her tur 13 adımda işlenir: emirlerin toplanması, rota ve yol emirleri, yetenekler, birimlerin rotada ilerlemesi, savaşlar, sayaçlar, tespit ve kazanma denetimi.
- Savaşta saldıran güç, savunan gücü kesin olarak aşarsa bölgenin denetimi değişir; arazi, tahkimat ve lider birimler gücü etkiler.
- Dark Side'ın Nazgul birimleri belirli bir mesafedeki Ring Bearer'ı tespit eder; oyunun ilk turlarında tespit kapalıdır.
- Light Side Ring Bearer yok etme bölgesindeyken yüzüğü yok etme emri verirse ve orada Dark Side birimi yoksa kazanır; Dark Side, Ring Bearer o tur açığa çıkmışsa (Nazgul tespiti ya da gözetimli yoldan geçiş) ve bir Nazgul onunla aynı bölgedeyse kazanır; azami tur dolarsa oyun berabere biter.
- Her oyuncu kendi tarafının görünümünü görür; Ring Bearer'ın gerçek konumu yalnızca Light Side'a gider.
- Emirler gönderildikleri anda doğrulanır; hatalı emirler ayrı bir kuyruğa düşer.
- Light Side rota risk analizini, Dark Side Nazgul müdahale analizini isteyebilir.
- Oyun sürerken olaylar tarayıcıya canlı akar; oyuncular turu elle bitirebilir.

## 4. Mimari

### 4.1 Genel yapı
Oyuncular tarayıcıdan bir ters vekile bağlanır; vekil statik arayüzü sunar ve istekleri üç özdeş oyun sunucusu örneğine dağıtır. Sunucu örnekleri oyun durumunu ve olayları mesaj kuyruğu kümesinde tutar; iki akış işleme uygulaması aynı kümeden okuyup yazarak emirleri doğrular ve rota emirlerine risk puanı ekler.

```mermaid
flowchart TB
    IS["İstemci"]
    TV["Ters vekil"]
    OS["Oyun sunucusu"]
    OG["Olay günlüğü"]
    ED["Emir doğrulayıcı"]
    RZ["Rota risk zenginleştirici"]
    SK["Şema kayıt servisi"]

    IS -->|"istek ve canlı akış"| TV
    TV -->|"dağıtılan istek"| OS
    OS -->|"emir ve olay"| OG
    OG -->|"olay akışı"| OS
    OG -->|"ham emir"| ED
    ED -->|"doğrulanmış emir"| OG
    OG -->|"doğrulanmış emir"| RZ
    RZ -->|"zenginleşmiş emir"| OG
    OS -.->|"şema sorgusu"| SK
```

- **İstemci:** Oyuncunun tarayıcısında çalışan statik arayüzdür.
- **Ters vekil:** Arayüz dosyalarını sunar, API isteklerini sunucu örneklerine sırayla dağıtır ve canlı akış bağlantılarını tamponlamadan iletir (nginx).
- **Oyun sunucusu:** Aynı programın üç örneğidir; her örnek HTTP isteklerine yanıt verir, olayları tüketir, kendi önbelleğini günceller ve uygun örnek turu işler.
- **Olay günlüğü:** Emirleri, durum anlık görüntülerini ve olayları konular halinde saklayan, üç aracılı (broker) bir kümedir (Kafka); aracıların koordinasyonu ayrı bir koordinasyon servisine (ZooKeeper) bağlıdır.
- **Emir doğrulayıcı:** Ham emirleri kurallara göre denetler ve sonucu doğrulanmış emir ya da hatalı emir olarak yazar.
- **Rota risk zenginleştirici:** Rota emirlerine risk puanı ekler ve emri aynı konuya geri yazar.
- **Şema kayıt servisi:** Konulardaki kayıtların Avro şemalarını saklar; Go sunucuları ve iki akış uygulaması kayıtları bu şemalarla kodlar ve çözer (Schema Registry).
- **Parçalar arası iletişim:** Tarayıcı ile sunucu arasında HTTP ve Server-Sent Events (SSE, sunucudan tarayıcıya tek yönlü canlı akış) kullanılır; sunucu ve akış uygulamaları ile olay günlüğü arasında Avro kodlu kayıtlar taşınır.

### 4.2 İstemci
İstemci, tek sayfalık bir arayüzdür. Oyuncu tarafını seçer, harita üzerinden bölge ve birim seçer, birimin o tur verebileceği emirleri sunucudan öğrenir ve emri gönderir. Sunucudan gelen canlı olaylar haritayı ve olay listesini günceller; durum ayrıca düzenli aralıklarla yeniden okunur.

```mermaid
flowchart TB
    UC["Üst çubuk"]
    HR["Harita"]
    EP["Emir paneli"]
    AP["Analiz paneli"]
    OL["Olay listesi"]
    OS["Oyun sunucusu"]

    UC -->|"başlat ve bitir"| OS
    HR -->|"bölge seçimi"| EP
    EP -->|"emir"| OS
    AP -->|"analiz isteği"| OS
    OS -->|"canlı olay"| OL
    OS -->|"oyun durumu"| HR
```

- **Üst çubuk:** Oyuncu tarafını seçer, tur numarasını ve kalan süreyi gösterir, oyunu başlatır ve turu bitirir.
- **Harita:** Bölgeleri, yolları ve birimleri bir SVG harita üzerinde çizer; oyuncu bir bölgeye tıklayınca o bölgedeki karakterleri görür.
- **Emir paneli:** Seçilen birim için sunucunun bildirdiği emir türlerini gösterir ve hedef yol ya da bölgeyi harita üzerinde seçtirerek emri gönderir.
- **Analiz paneli:** Light Side için rota risk analizini, Dark Side için müdahale analizini ister ve sonucu gösterir.
- **Olay listesi:** Canlı akıştan gelen olayları sıralar; oyun biterse kazananı gösterir.
- **Oyun sunucusu:** Bu kutu, Oyun sunucusu bölümündeki örneklerden birini ters vekil üzerinden temsil eder.

### 4.3 Oyun sunucusu
Oyun sunucusu üç örnek olarak çalışır; her örnek aynı olay konularını kendi tüketici grubuyla (consumer group, aynı konuyu birlikte okuyan tüketiciler) okur ve oyun durumunun bir kopyasını bellekte tutar. Doğrulanmış emirler hem ortak bir grup hem örneğe özel bir grup üzerinden okunur; ortak gruptaki ilk bölümün sahibi olan örnek leader'dır (turu ilerleten örnek) ve yalnızca leader turu işler. Diğer örnekler HTTP isteklerine yanıt verir ve olayları tarayıcılara iletir.

**Dağıtım katmanı**

```mermaid
flowchart TB
    HI["HTTP işleyicileri"]
    OT["Olay tüketicileri"]
    OY["Olay yönlendirici"]
    SY["SSE yayıncı"]
    OB["Önbellek yöneticisi"]
    TM["Tur motoru"]
    OU["Olay üreticileri"]
    AH["Analiz hatları"]

    OT -->|"olaylar"| OY
    OY -->|"taraf başına olay"| SY
    OY -->|"durum güncellemesi"| OB
    OY -->|"emir ve tur isteği"| TM
    TM -->|"yeni durum"| OB
    TM -->|"olay kaydı"| OU
    HI -->|"emir ve komut"| OU
    HI -->|"durum okuma"| OB
    HI -->|"analiz isteği"| AH
```

- **HTTP işleyicileri:** Oyunu başlatma, emir alma, turu bitirme, durum okuma, emir türlerini listeleme, analiz ve canlı akış uç noktalarını sunar; Dark Side için durum yanıtında Ring Bearer konumunu boşaltır.
- **Olay tüketicileri:** Her konu ve tüketici grubu çifti için ayrı bir tüketici çalışır; kayıtları çözüp tek bir ortak kanala yazar.
- **Olay yönlendirici:** Tek bir goroutine'dir (Go'nun hafif eşzamanlı çalışma birimi) ve hangi olayın hangi tarafa, önbelleğe ya da tur motoruna gideceğini belirler.
- **SSE yayıncı:** Her taraf için ayrı abone kümesi tutar ve olayı o tarafın tarayıcı bağlantılarına iletir; yavaş bir bağlantıya giden olay düşer.
- **Önbellek yöneticisi:** Önbelleğin tek sahibidir; okuma, tam değiştirme ve parça güncelleme isteklerini sırayla işler (Sunucu bellek önbelliği bölümüne bakın).
- **Tur motoru:** Doğrulanmış emirleri biriktirir ve leader ise turu işler; iç yapısı aşağıdaki katmandadır.
- **Olay üreticileri:** Tekrar yazımı önleyen (idempotent) bir üretici sıradan emir ve olayları, işlem destekli (transactional) ikinci bir üretici durum anlık görüntülerini, oyun sonu kaydını ve oturum sıfırlama kaydını yazar.
- **Analiz hatları:** Önbelleğin bir kopyası üzerinde, her biri dört işçiyle ve 2 saniyelik zaman aşımıyla çalışır; süre dolarsa kısmi sonuç döner.

**Tur motoru**

Bu katman Tur motoru kutusunun içini gösterir. Motor, leader olduğunda turu işler; tur, oyuncunun "turu bitir" komutuyla ya da bir saatlik güvenlik zamanlayıcısıyla başlar.

```mermaid
flowchart TB
    OY["Olay yönlendirici"]
    subgraph TM["Tur motoru"]
        EL["Emir listesi"]
        LD["Leader denetimi"]
        TI["Tur işlemcisi"]
        SC["Savaş çözümü"]
        TK["Tespit ve kazanma"]
    end
    OB["Önbellek yöneticisi"]
    OU["Olay üreticileri"]

    OY -->|"doğrulanmış emir"| EL
    OY -->|"tur isteği"| LD
    EL -->|"bekleyen emirler"| TI
    LD -->|"izin"| TI
    TI -->|"saldırı emri"| SC
    TI -->|"tur sonu"| TK
    TI -->|"yeni durum"| OB
    TI -->|"olay kaydı"| OU
```

- **Emir listesi:** Motor gelen doğrulanmış emirleri bekleyen listeye ekler; aynı birim, tur ve emir türü için ikinci kaydı yok sayar.
- **Leader denetimi:** Motor turu yalnızca bu örnek, ortak gruptaki ilk bölümün sahibiyse ilerletir.
- **Tur işlemcisi:** Motor 13 adımı sırayla işler ve yeni durumu ile üretilecek olayları döndürür.
- **Savaş çözümü:** Saldıran ve savunan gücü arazi, tahkimat ve lider bonuslarıyla hesaplar, hasarı dağıtır ve bölge denetimini günceller.
- **Tespit ve kazanma:** Her Nazgul için grafta Ring Bearer'a uzaklığı tespit menzilleriyle karşılaştırır ve tur sonunda kazanma ya da beraberlik koşullarını denetler.

### 4.4 Emir doğrulayıcı
Emir doğrulayıcı, ham emir konusunu okuyan bir akış işleme uygulamasıdır. Her emri, olay günlüğündeki güncel oyun durumuyla karşılaştırarak sırayla kurallardan geçirir; ilk başarısız kuralda emri hata koduyla birlikte hatalı emir konusuna, tüm kurallar geçerse doğrulanmış emir konusuna yazar.

```mermaid
flowchart TB
    HE["Ham emirler"]
    DD["Durum depoları"]
    KZ["Kural zinciri"]
    TG["Tekrar koruması"]
    DO["Doğrulanmış emirler"]
    HA["Hatalı emirler"]

    HE -->|"emir"| KZ
    DD -->|"tur, birim, yol, bölge"| KZ
    KZ -->|"emir geçmişi"| TG
    KZ -->|"geçerli emir"| DO
    KZ -->|"hatalı emir"| HA
```

- **Ham emirler:** Uygulama oyuncuların gönderdiği emirleri üç bölümlü ham emir konusundan okur.
- **Durum depoları:** Uygulama oturum, birim, yol ve bölge anlık görüntülerini dört global durum deposunda (her uygulama örneğinde tam kopyası bulunan depo) tutar; her depo yalnızca kendi anlık görüntü türünü kabul eder.
- **Kural zinciri:** Uygulama şu denetimleri sırayla yapar: yanlış tur, başka tarafın birimi, rota emrinin ilk yolunun engelli olması, yol emirlerinde birimin yolun uçlarında olmaması, saldırı hedefinin komşu ve düşman denetiminde olmaması, Maia yeteneğinin bekleme süresinde ya da geçersiz hedefte olması, aynı birimin aynı turda ikinci emri.
- **Tekrar koruması:** Uygulama tur içindeki emirleri birim, tur ve oturum başlangıç zamanıyla anahtarlanan yerel bir depoda saklar.
- **Doğrulanmış emirler:** Uygulama geçerli emirleri, rota risk alanı boş olarak doğrulanmış emir konusuna yazar.
- **Hatalı emirler:** Uygulama başarısız emri dead-letter queue'ya (hatalı kayıt kuyruğu) hata kodu, ileti, kaynak konum ve ham yükle yazar.

### 4.5 Rota risk zenginleştirici
Rota risk zenginleştirici, doğrulanmış emir konusunu okuyan ikinci bir akış işleme uygulamasıdır. Yalnızca rota atama ve rota yönlendirme emirlerini alır, rotadaki yolların ve bölgelerin güncel durumundan bir risk puanı hesaplar ve emri puan ve tehlikeli yol listeleriyle aynı konuya geri yazar.

```mermaid
flowchart TB
    DE["Doğrulanmış emirler"]
    RF["Rota filtresi"]
    RH["Risk hesaplayıcı"]
    DS["Durum depoları"]
    HV["Harita verisi"]
    ZE["Zenginleşmiş emirler"]

    DE -->|"emir"| RF
    RF -->|"rota emri"| RH
    DS -->|"yol, bölge, birim"| RH
    HV -->|"bağlantılar"| RH
    RH -->|"puanlı emir"| ZE
```

- **Doğrulanmış emirler:** Uygulama emirleri doğrulanmış emir konusundan okur.
- **Rota filtresi:** Uygulama yalnızca rota atama ve rota yönlendirme emirlerini ve henüz puanlanmamış olanları geçirir.
- **Risk hesaplayıcı:** Uygulama puanı rotadaki varış bölgelerinin tehdit düzeylerinin toplamı, yolların gözetim düzeyi toplamı çarpı üç, tehdit altındaki yol sayısı çarpı iki, engelli yol sayısı çarpı beş ve rotaya iki adım içindeki aktif Nazgul sayısı çarpı ikinin toplamı olarak hesaplar.
- **Durum depoları:** Uygulama yol, bölge ve birim anlık görüntülerini üç global durum deposunda tutar.
- **Harita verisi:** Uygulama yolların uç bölgelerini ve bölgeler arası adım uzaklığını yapılandırma dosyasındaki haritadan alır.
- **Zenginleşmiş emirler:** Uygulama puanı, tehdit altındaki yol listesini ve engelli yol listesini emre ekleyip doğrulanmış emir konusuna geri yazar.

### 4.6 Olay günlüğü
Olay günlüğü, oyunun tek kalıcı kaynağıdır: tüm emirler, durum anlık görüntüleri ve olaylar konularda durur. Her konu üç kopyayla saklanır ve en az iki kopya yazıldığında kayıt kabul edilir; böylece bir aracı kaybı veri kaybettirmez.

- **Ham emirler:** Sunucu her emri oyuncu anahtarıyla bu konuya yazar; konunun 3 bölümü vardır ve kayıtlar 1 saat saklanır.
- **Doğrulanmış emirler:** Emir doğrulayıcı geçerli emirleri, rota risk zenginleştirici zenginleşmiş emirleri bu konuya yazar; konunun 6 bölümü vardır ve kayıtlar 1 saat saklanır.
- **Dünya olayları:** Sunucu birim, bölge ve yol için ayrı birer konuya, kendi kimliğini anahtar yaparak hem olayları hem tam anlık görüntüleri yazar; her konunun 6 bölümü vardır ve kayıtlar 7 gün saklanır.
- **Oturum durumu:** Sunucu güncel turu ve tur başlangıç zamanını tek bölümlü, sıkıştırılmış (compacted) bir konuya "current" anahtarıyla yazar; konu her anahtar için en son kaydı tutar.
- **Yayın:** Sunucu dünya özetini, oyun sonu kaydını, tur ilerletme isteğini ve oturum sıfırlama kaydını tek bölümlü bir konuya yazar; kayıtlar 1 saat saklanır.
- **Yüzük konumu ve tespit konuları:** Sunucu Ring Bearer'ın gerçek konumunu yalnızca Light Side'a gidecek tek bölümlü bir konuya, tespit olaylarını yalnızca Dark Side'a gidecek iki bölümlü bir konuya yazar; kayıtlar 1 saat saklanır.
- **Hatalı emirler:** Emir doğrulayıcı reddettiği emirleri 3 bölümlü bir konuya yazar; kayıtlar 7 gün saklanır.
- **Bütünlük ve şema:** Durum anlık görüntüleri ve oyun sonu kaydı işlem içinde yazılır, Go sunucularının tüketicileri yalnızca tamamlanmış işlemleri okur; her konunun kayıtları şema kayıt servisindeki şemalarla kodlanır ve doğrulanmış emir şeması üç sürümde (yalın, risk puanlı, puanlı ve yol listeli) geriye uyumlu biçimde evrilir.

### 4.7 Sunucu bellek önbelliği
Her sunucu örneği oyun durumunun bir kopyasını kendi belleğinde tutar. Kopya, olay konularından gelen anlık görüntülerle ve leader'ın işlediği turların sonucuyla güncellenir; okuyanlar her seferinde derin bir kopya alır, böylece canlı duruma dokunamaz.

- **Dünya durumu:** Her örnek güncel turu, turun başlangıç zamanını, birim ayarlarını ve oyun bitmişse kazananı ile nedenini saklar; yeni oyunda tur sıfırlanınca kazanan silinir.
- **Birimler:** Her örnek her birimin bölgesini, gücünü, durumunu (aktif, yok edilmiş ya da yeniden doğuyor), bekleme ve yeniden doğma sayaçlarını, rotasını ve yoldaki kalan tur sayısını saklar.
- **Bölgeler:** Her örnek her bölgenin denetleyen tarafını, arazisini, özel rolünü, tehdit düzeyini ve tahkimat durumunu saklar.
- **Yollar:** Her örnek her yolun durumunu, gözetim düzeyini, geçici açıklık süresini ve engelleyen birimi saklar.
- **Light Side görünümü:** Her örnek Ring Bearer'ın gerçek bölgesini ve atanmış rotasını Light Side için ayrı bir alanda saklar; Dark Side yanıtlarından bu alan atılır.
- **Dark Side görünümü:** Her örnek Dark Side'ın Ring Bearer'ı en son tespit ettiği bölgeyi ve turu saklar; gerçek konum alanı her zaman boştur.
- **Bütünlük ve saklama:** Önbellek yalnızca bellekte durur ve süreçle birlikte kaybolur; tek bir goroutine tüm yazma ve okumaları sırayla işler.

## 5. Temel akışlar

### 5.1 Emir verme ve turu ilerletme
Bir oyuncu bir birime emir verir, turu bitirir ve sonuç iki tarafa canlı olarak ulaşır.

```mermaid
sequenceDiagram
    participant IS as İstemci
    participant OS as Oyun sunucusu
    participant OG as Olay günlüğü
    participant ED as Emir doğrulayıcı

    IS->>OS: emir gönder
    OS->>OG: ham emir
    OS-->>IS: emir kabul edildi
    OG->>ED: ham emir
    alt kurallar geçerli
        ED->>OG: doğrulanmış emir
    else kural ihlali
        ED->>OG: hatalı emir
    end
    IS->>OS: turu bitir
    OS->>OG: tur ilerletme isteği
    OG->>OS: emirler ve istek
    OS->>OG: olaylar ve yeni durum
    OG->>OS: olaylar
    OS-->>IS: canlı olay
```

- Sunucu emri hemen kabul eder; doğrulama sonucunu beklemez, yani oyuncu hatalı emri bu yanıttan öğrenemez.
- Tur ilerletme isteğini her örnek okur, ama yalnızca leader turu işler; diğer örnekler isteği yok sayar.
- Leader, doğrulanmış emirleri iki ayrı tüketici grubundan alır ve tekilleştirir; bir turdan fazla geride kalmış emri atar.
- Rota emirleri doğrulanmış emir konusundan geçerken rota risk zenginleştirici tarafından puanlanıp aynı konuya yazılır; leader aynı birim, tur ve emir türü için ilk gelen kaydı işler.
- Tur sonunda leader durum anlık görüntülerini işlem içinde yazar, ardından yeni durumu kendi önbelleğine uygular; oyun bittiyse işlem destekli üretici oyun sonu kaydını bir kez yazar.
- Her örnek olayları kendi önbelliğine ve bağlı tarayıcılara iletir; tarayıcı gelen olayla haritayı günceller.

### 5.2 Ring Bearer konumunun gizlenmesi
Ring Bearer'ın gerçek konumu Dark Side'a hiçbir yoldan ulaşmaz; bu akış ana akıştan farklı olarak taraf başına ayrı yayını gösterir.

```mermaid
sequenceDiagram
    participant OS as Oyun sunucusu
    participant OG as Olay günlüğü
    participant LI as Light istemcisi
    participant DI as Dark istemcisi

    OS->>OG: birim durumu, Ring Bearer bölgesi boş
    OS->>OG: gerçek konum, yalnızca Light konusu
    OS->>OG: tespit olayı, yalnızca Dark konusu
    OG->>OS: tüm konular
    OS-->>LI: olaylar ve gerçek konum
    OS-->>DI: olaylar ve tespit, konum yok
    DI->>OS: oyun durumunu oku
    OS-->>DI: Ring Bearer bölgesi boş
```

- Ring Bearer'ın birim kaydı herkese açık konuya bölgesi ve rotası boş yazılır; gerçek bölge yalnızca Light Side'a özel konuya gider.
- Olay yönlendirici gerçek konumu yalnızca Light Side yayınına, tespit olaylarını yalnızca Dark Side yayınına verir; yayın konusundaki dünya özetinde Ring Bearer bölgesi Dark Side için boşaltılır.
- Her örnek gerçek konumu yalnızca Light Side'a özel konudan alıp önbelleğindeki Light Side görünümüne ve Ring Bearer biriminin bölgesine yazar; leader olmayan örnekler de aynı konumu böylece bilir.
- Dark Side görünümü yalnızca son tespit bölgesini ve turunu bilir; gerçek konum alanı hiçbir kod yolunda doldurulmaz.
- Dark Side durum isteğinde sunucu Ring Bearer'ın bölgesini ve rotasını boşaltır ve Light Side görünümünü atar.

### 5.3 Oyunu başlatma
Bir oyuncu oyunu başlatır; bu akış, yapılandırmadan tüm sistemin ortak başlangıç durumunun kurulmasını gösterir.

```mermaid
sequenceDiagram
    participant IS as İstemci
    participant OS as Oyun sunucusu
    participant OG as Olay günlüğü
    participant ED as Emir doğrulayıcı

    IS->>OS: oyunu başlat
    OS->>OS: yapılandırmadan başlangıç durumu kur
    OS->>OG: tur 0 anlık görüntüleri, işlem içinde
    OS->>OG: Ring Bearer başlangıç konumu
    OS->>OG: oturum sıfırlama, işlem içinde
    OG->>ED: oturum ve durum anlık görüntüleri
    OG->>OS: sıfırlama kaydı
    OS-->>IS: tamam
```

- Sunucu, daha önce kalan durumu dikkate almaz; her başlatmada durumu yapılandırmadan yeniden kurar.
- Tur 0'ın anlık görüntüleri emir doğrulayıcının durum depolarını doldurur; oturum kaydının zaman damgası yeni oturumun başlangıcı olur ve tekrar korumasının eski oyunun kayıtlarına takılmasını önler.
- Sıfırlama kaydını her sunucu örneği okur ve bekleyen emir listesini temizler.
- Ring Bearer'ın başlangıç konumu yalnızca Light Side'a özel konuya yazılır; bu yazma başarısız olursa oyun yine başlar ve konum ilk hareketle öğrenilir.

## 6. Teknoloji
- **Go 1.22:** Oyun sunucusu, tur kuralları ve iki analiz hattı yazılır; HTTP yönlendirme için gorilla/mux, Kafka istemcisi için confluent-kafka-go, Avro kodlama için hamba/avro ve şema kaydı için srclient kullanılır.
- **Java 17 ve Kafka Streams:** Emir doğrulayıcı ve rota risk zenginleştirici iki ayrı Maven modülü olarak yazılır; Confluent Avro serde ve Typesafe Config kullanılır.
- **Apache Kafka (Confluent 7.6) ve ZooKeeper:** Üç aracılı olay günlüğü kümesini kurar.
- **Confluent Schema Registry:** Avro şemalarını saklar; şemalar bir betikle kayda geçirilir.
- **nginx:** Statik arayüzü sunar ve istekleri üç sunucu örneğine dağıtır.
- **Docker Compose:** Tüm sistemi (aracılar, şema kaydı, iki akış uygulaması, üç sunucu, vekil) tek komutla ayağa kaldırır.
- **HTML, CSS, JavaScript ve SVG:** Çerçevesiz arayüzü ve haritayı oluşturur; canlı akış için tarayıcının EventSource arayüzü kullanılır.
- **Go testleri ve Makefile:** Kural testleri Docker ve Kafka olmadan çalışır; yarış denetimi için ayrı bir kapsayıcılı hedef bulunur.

## 7. Önemli tasarım kararları
- **Turu tek bir leader işler:** Tur durumunu tek yazıcı üretir; böylece iki örnek aynı turu iki kez ilerletmez. Bedeli, tur ilerlemesinin tüketici grubu atamasına bağlı olması ve yeniden dengeleme sırasında mantığının zor izlenmesidir.
- **Ring Bearer'ın gerçek konumu hiçbir ortak konuya yazılmaz:** Dark Side konumu ham olay akışından çıkaramaz. Bedeli, konumun yalnızca Light Side'a özel konudan alınıp önbelleğe ve motora ayrıca eklenmesi gerektiğidir.
- **Birim davranışı yapılandırmadan okunur, kodda birim kimliği yazılmaz:** Davranış sınıf, taraf ve alan değerleriyle seçilir; böylece yeni bir birim ya da bölge yapılandırmayla eklenir.
- **Akış uygulamalarında global durum depoları kullanılır:** Ham emir konusu üç bölümlü, oturum konusu tek bölümlüdür, tablolar emir akışıyla aynı bölümlenmez; global depo her uygulama örneğinde tam içerik sağlar.
- **Durum anlık görüntüleri işlem içinde yazılır ve Go sunucuları yalnızca tamamlanmış işlemleri okur:** Yarım bir tur ya da sıfırlama sunucu örneklerinde görünmez; oyun sonu kaydı da yalnızca bir kez görünür.
- **Canlı akış kayıpları tolere edilir, durum kayıpları edilmez:** Yavaş bir tarayıcı bağlantısına giden olay düşer, ama önbellek ve motor kanalları engelleyerek bekler; tarayıcı durumu düzenli aralıkla yeniden okuyarak kaybı telafi eder.
- **Turu oyuncu ilerletir ve bir saatlik zamanlayıcı yalnızca güvenlik ağıdır:** Terk edilmiş oyun da eninde sonunda sonlanır.
- **Doğrulanmış emir şeması geriye uyumlu üç sürümle evrilir:** Eski sürümü okuyan tüketiciler çalışmaya devam eder.
- **Motor emirleri tekilleştirir:** Her emir hem ortak gruptan hem örneğe özel gruptan geldiği için aynı birim, tur ve emir türü bir kez işlenir; bedeli, aynı tür ikinci emrin sessizce yok sayılmasıdır.

## 8. Terimler
| Bizim ad | Standart ad | Açıklama |
|---|---|---|
| Light Side / Dark Side | FREE_PEOPLES / SHADOW | Oyuncu tarafları; arayüzde LIGHT ve DARK, kayıtlarda FREE_PEOPLES ve SHADOW olarak geçer. |
| Topology 1 | Kafka Streams topology | Emir doğrulayıcı akış uygulaması. |
| Topology 2 | Kafka Streams topology | Rota risk zenginleştirici akış uygulaması. |
| KTable | Global state store | Konudaki anlık görüntülerin son hâlini tutan, uygulama örneğinde tam kopyası bulunan depo. |
| DLQ | Dead-letter queue | Doğrulamayı geçemeyen emirlerin yazıldığı kuyruk. |
| SSE | Server-Sent Events | Sunucudan tarayıcıya tek yönlü canlı olay akışı. |
| Snapshot kaydı | State snapshot | Bir birimin, yolun ya da bölgenin tam durumunu taşıyan kayıt. |
| Ring Bearer | Ring Bearer | Light Side'ın yok etme bölgesine ulaştırmaya çalıştığı, gerçek konumu gizli birim. |
| Nazgul | Nazgul | Dark Side'ın Ring Bearer'ı tespit eden, menzil değeri olan birimleri. |
| Maia | Maia | Bekleme süresi olan özel yetenekli birim sınıfı. |
