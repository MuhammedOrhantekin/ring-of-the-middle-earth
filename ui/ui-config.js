// Client-side lookup tables. Keep in sync with config/map.conf and config/units.conf.
// Bu dosya oyun kurallarini calistirmaz; yalnizca UI etiketlerini, renkleri
// ve her emir tipinin hangi hedef alanini dolduracagini tarif eder.

// Turn duration (seconds). Must match config/units.conf turn-duration-seconds.
const TURN_DURATION_SECONDS = 60;

const REGION_DISPLAY_NAME = {
  "the-shire": "The Shire", "bree": "Bree", "tharbad": "Tharbad",
  "weathertop": "Weathertop", "rivendell": "Rivendell", "fangorn": "Fangorn",
  "fords-of-isen": "Fords of Isen", "rohan-plains": "Rohan Plains",
  "moria": "Moria", "helms-deep": "Helm's Deep", "isengard": "Isengard",
  "edoras": "Edoras", "lothlorien": "Lothlórien", "dead-marshes": "Dead Marshes",
  "emyn-muil": "Emyn Muil", "minas-tirith": "Minas Tirith", "ithilien": "Ithilien",
  "osgiliath": "Osgiliath", "minas-morgul": "Minas Morgul",
  "cirith-ungol": "Cirith Ungol", "mordor": "Mordor", "mount-doom": "Mount Doom",
};

const CONTROL_COLOR = {
  // Region control colors are reused by unit badges so side ownership stays
  // visually consistent across the map.
  FREE_PEOPLES: "#4b7bec",
  SHADOW:       "#eb3b5a",
  NEUTRAL:      "#a5b1c2",
};

const PATH_STATUS_COLOR = {
  OPEN:             "#888",
  THREATENED:       "#f5a742",
  BLOCKED:          "#eb3b5a",
  TEMPORARILY_OPEN: "#22c8e8",
};

// Surveillance (0–3) is the Dark Side's "eyes on this path". The line's dash is
// reserved for path COST (cost-2 = broken), so surveillance shows instead as a
// row of amber pips at the path midpoint (one pip per level) plus extra width.
const SURV_PIP_COLOR = "#ffd34d";

const SIDE_FOR_PLAYER = {
  LIGHT: "FREE_PEOPLES",
  DARK:  "SHADOW",
};

const SIDE_LABEL = {
  FREE_PEOPLES: "Işık",
  SHADOW: "Gölge",
  NEUTRAL: "Tarafsız",
};

const UNIT_CLASS_LABEL = {
  RingBearer: "Yüzük Taşıyıcı",
  FellowshipGuard: "Muhafız",
  GondorArmy: "Gondor Ordusu",
  Maia: "Maia",
  Nazgul: "Nazgûl",
  UrukHaiLegion: "Uruk-hai Lejyonu",
};

const UNIT_STATUS_LABEL = {
  ACTIVE: "Aktif",
  DESTROYED: "Yok edildi",
  RESPAWNING: "Geri dönüyor",
};

const TERRAIN_LABEL = {
  PLAINS: "Ova",
  SWAMP: "Bataklık",
  MOUNTAINS: "Dağ",
  FOREST: "Orman",
  FORTRESS: "Kale",
  VOLCANIC: "Volkanik",
};

const PATH_STATUS_LABEL = {
  OPEN: "Açık",
  THREATENED: "Tehdit altında",
  BLOCKED: "Kapalı",
  TEMPORARILY_OPEN: "Geçici açık",
};

// Each order type describes UI copy, target collection, and outgoing payload field.
const ORDER_PARAM_SCHEMA = {
  // kind:
  //   none          -> order is ready after unit/action selection
  //   single-path   -> one SVG path click fills field
  //   multi-path    -> repeated path clicks build an ordered route
  //   single-region -> one region click fills field
  ASSIGN_ROUTE: {
    kind: "multi-path",
    field: "pathIds",
    title: "Rota Ata",
    description: "Yüzük taşıyıcı için güvenli bir yol zinciri seç.",
    instruction: "Haritada parlayan yollara sırayla tıkla.",
    empty: "Henüz rota seçilmedi.",
    confirm: "Rotayı Onayla",
  },
  REDIRECT_UNIT: {
    kind: "multi-path",
    field: "newPathIds",
    title: "Rotayı Değiştir",
    description: "Bu birim için sıfırdan yeni bir rota oluştur.",
    instruction: "Bulunduğu şehirden başlayarak parlayan yollara sırayla tıkla.",
    empty: "Henüz yeni rota seçilmedi.",
    confirm: "Yeni Rotayı Onayla",
  },
  DESTROY_RING: {
    kind: "none",
    title: "Yüzüğü Yok Et",
    description: "Mount Doom'da Yüzük'ü yok etmeyi dene.",
    instruction: "Ek hedef gerekmez.",
    empty: "Ek hedef yok.",
    confirm: "Yüzüğü Yok Et",
  },
  BLOCK_PATH: {
    kind: "single-path",
    field: "pathId",
    title: "Yolu Kapat",
    description: "Karakterin bulunduğu şehre bağlı bir yolu kapat.",
    instruction: "Haritada parlayan bir yola tıkla.",
    empty: "Bir yol seç.",
    confirm: "Yolu Kapat",
  },
  SEARCH_PATH: {
    kind: "single-path",
    field: "pathId",
    title: "Yolu Ara",
    description: "Bağlı bir yolda gözetimi artır.",
    instruction: "Haritada parlayan bir yola tıkla.",
    empty: "Bir yol seç.",
    confirm: "Aramayı Onayla",
  },
  MAIA_ABILITY: {
    kind: "single-path",
    field: "targetPathId",
    title: "Maia Yeteneği",
    description: "Gandalf yolu açar; Saruman yolu yozlaştırır.",
    instruction: "Yeteneğin uygulanacağı parlayan yolu seç.",
    empty: "Bir hedef yol seç.",
    confirm: "Yeteneği Kullan",
  },
  ATTACK_REGION: {
    kind: "single-region",
    field: "targetRegion",
    title: "Bölgeye Saldır",
    description: "Komşu ve düşman kontrollü bir bölgeye saldır.",
    instruction: "Haritada parlayan bir bölgeye tıkla.",
    empty: "Bir bölge seç.",
    confirm: "Saldırıyı Onayla",
  },
  REINFORCE_REGION: {
    // move-path: like the Ring Bearer's route but a single hop — the player
    // clicks an adjacent PATH and the unit moves to the region at its far end.
    // field holds the resolved destination region (payload), pathField holds
    // the clicked path (for highlight/preview).
    kind: "move-path",
    field: "targetRegion",
    pathField: "movePathId",
    title: "Takviye Gönder",
    description: "Karakteri komşu bir bölgeye, yolu izleyerek gönder.",
    instruction: "Haritada parlayan bir yola tıkla; karakter o yolun ucuna gider.",
    empty: "Bir yol seç.",
    confirm: "Takviyeyi Onayla",
  },
  FORTIFY_REGION: {
    kind: "none",
    title: "Bölgeyi Güçlendir",
    description: "Karakterin bulunduğu bölgeyi iki tur güçlendir.",
    instruction: "Ek hedef gerekmez.",
    empty: "Mevcut şehir güçlendirilecek.",
    confirm: "Güçlendir",
  },
  DEPLOY_NAZGUL: {
    kind: "single-region",
    field: "targetRegion",
    title: "Nazgûl Konuşlandır",
    description: "Nazgûl'u seçilen bölgeye taşı.",
    instruction: "Haritada parlayan bir bölgeye tıkla.",
    empty: "Bir bölge seç.",
    confirm: "Konuşlandır",
  },
};
