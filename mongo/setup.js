// Shards, colecciones e índices, roles y usuarios. Se corre en el router como admin.
const env = process.env
const sources = ['bluesky', 'wikimedia', 'mastodon', 'gdelt', 'carga'] // carga: tests/carga.sh

for (const s of ['s1', 's2']) {
  sh.addShard(`${s}/mongo-${s}-1:27017,mongo-${s}-2:27017,mongo-${s}-3:27017`)
}

// Una colección por fuente, repartida entre shards por hash del _id.
// Los datos crudos se borran solos a los 7 días: lo que se conserva son los resultados del análisis.
sh.enableSharding('raw')
const raw = db.getSiblingDB('raw')
const ttl = 7 * 24 * 3600
for (const src of sources) {
  sh.shardCollection(`raw.${src}`, { _id: 'hashed' })
  if (raw[src].getIndexes().some((i) => i.name === 'received_at_1')) {
    raw.runCommand({ collMod: src, index: { name: 'received_at_1', expireAfterSeconds: ttl } })
  } else {
    raw[src].createIndex({ received_at: 1 }, { expireAfterSeconds: ttl })
  }
}
// Consultas puntuales: últimas ediciones de una página y últimos posts de una cuenta
raw.wikimedia.createIndex({ 'data.title': 1, received_at: -1 })
raw.bluesky.createIndex({ 'data.did': 1, received_at: -1 })

// Capa analítica: datos limpios y enriquecidos (Spark escribe, analyst lee).
// Las colecciones grandes se reparten por hash del _id, igual que raw.
sh.enableSharding('curated')
const curated = db.getSiblingDB('curated')
const days = (n) => n * 24 * 3600
const ttlIndex = (coll, seconds) => {
  if (curated[coll].getIndexes().some((i) => i.name === 'received_at_1')) {
    curated.runCommand({ collMod: coll, index: { name: 'received_at_1', expireAfterSeconds: seconds } })
  } else {
    curated[coll].createIndex({ received_at: 1 }, { expireAfterSeconds: seconds })
  }
}
for (const coll of ['posts', 'edits', 'news']) {
  sh.shardCollection(`curated.${coll}`, { _id: 'hashed' })
  curated[coll].createIndex({ ts: 1 })
}
// Los posts tienen texto escrito por personas: viven lo mismo que en raw. Las ediciones solo
// tienen seudónimos y se guardan 30 días; las noticias de GDELT son públicas y no caducan.
ttlIndex('posts', days(7))
ttlIndex('edits', days(30))
curated.news.createIndex({ received_at: 1 })
curated.posts.createIndex({ source: 1, author: 1 })
curated.posts.createIndex({ entities: 1, ts: 1 })
curated.edits.createIndex({ wiki: 1, title: 1, ts: -1 })
curated.topic_windows.createIndex({ window_start: 1 })
curated.topic_windows.createIndex({ topic: 1, window_start: 1 })
curated.article_hours.createIndex({ hour: 1 })
curated.article_hours.createIndex({ wiki: 1, title: 1, hour: 1 })
curated.clusters.createIndex({ first_seen: 1 })
curated.quality.createIndex({ window_start: 1 })

// Roles y usuarios
const admin = db.getSiblingDB('admin')

if (!admin.getRole('ingesta')) {
  admin.createRole({
    role: 'ingesta',
    privileges: [{ resource: { db: 'raw', collection: '' }, actions: ['find', 'insert', 'update'] }],
    roles: [],
  })
}

const users = {
  ingestor: [env.MONGO_INGESTOR_PASSWORD, [{ role: 'ingesta', db: 'admin' }]],
  spark: [env.MONGO_SPARK_PASSWORD, [{ role: 'read', db: 'raw' }, { role: 'readWrite', db: 'curated' }]],
  analyst: [env.MONGO_ANALYST_PASSWORD, [{ role: 'read', db: 'curated' }]],
}

for (const [user, [pwd, roles]] of Object.entries(users)) {
  if (admin.getUser(user)) admin.updateUser(user, { pwd, roles })
  else admin.createUser({ user, pwd, roles })
}

print('Shards:', db.adminCommand({ listShards: 1 }).shards.map((s) => s._id).join(', '))
print('Usuarios:', admin.getUsers().users.map((u) => u.user).join(', '))
