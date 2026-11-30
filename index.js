const http = require("http");
const crypto = require("crypto");
const admin = require("firebase-admin");
const { S3Client, PutObjectCommand, HeadObjectCommand } = require("@aws-sdk/client-s3");

// Firebase: verifica quién sube archivos y envía las notificaciones
const serviceAccount = JSON.parse(process.env.FIREBASE_KEY);
admin.initializeApp({ credential: admin.credential.cert(serviceAccount) });
const db = admin.firestore();
const messaging = admin.messaging();

// Filebase: almacenamiento compatible con S3
const BUCKET = process.env.FILEBASE_BUCKET;
const s3 = new S3Client({
  endpoint: "https://s3.filebase.io",
  region: "us-east-1",
  credentials: {
    accessKeyId: process.env.FILEBASE_KEY,
    secretAccessKey: process.env.FILEBASE_SECRET
  },
  forcePathStyle: true
});

const MAX_FILE_BYTES = 20 * 1024 * 1024;
const MAX_BODY_BYTES = 30 * 1024 * 1024;

function send(res, code, obj) {
  res.writeHead(code, { "Content-Type": "application/json" });
  res.end(JSON.stringify(obj));
}

// Lee todo el cuerpo de la petición antes de responder (evita cortar la conexión a mitad)
function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on("data", (chunk) => {
      size += chunk.length;
      if (size > limit) {
        reject(new Error("too_large"));
      } else {
        chunks.push(chunk);
      }
    });
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

// Espera un momento
function wait(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

// Filebase calcula el CID un momento después de subir el archivo, así que se reintenta
async function getCid(key) {
  for (let i = 0; i < 8; i++) {
    const head = await s3.send(new HeadObjectCommand({ Bucket: BUCKET, Key: key }));
    const cid = head.Metadata && head.Metadata.cid;
    if (cid) return cid;
    console.log(`CID aún no disponible, intento ${i + 1}`);
    await wait(2000);
  }
  return null;
}

async function handleUpload(req, res) {
  try {
    // 1. Leer todo el archivo primero
    const raw = await readBody(req, MAX_BODY_BYTES);
    const body = JSON.parse(raw);

    // 2. Verificar que quien sube tiene sesión en Spark
    const auth = req.headers.authorization || "";
    const idToken = auth.startsWith("Bearer ") ? auth.slice(7) : "";
    try {
      await admin.auth().verifyIdToken(idToken);
    } catch (e) {
      console.error("Token no válido:", e.message);
      return send(res, 401, { error: "unauthorized" });
    }

    // 3. Revisar el tamaño del archivo
    const bytes = Buffer.from(body.data || "", "base64");
    console.log(`Subiendo "${body.name}" de ${bytes.length} bytes`);
    if (bytes.length === 0) return send(res, 400, { error: "empty" });
    if (bytes.length > MAX_FILE_BYTES) return send(res, 413, { error: "too_large" });

    const safeName = String(body.name || "documento")
      .replace(/[^a-zA-Z0-9._-]/g, "_")
      .slice(0, 80);
    const key = `${crypto.randomBytes(12).toString("hex")}-${safeName}`;

    // 4. Subir a Filebase
    await s3.send(new PutObjectCommand({
      Bucket: BUCKET,
      Key: key,
      Body: bytes,
      ContentType: body.mime || "application/octet-stream"
    }));
    console.log("Archivo subido a Filebase:", key);

    // 5. Obtener el enlace
    const cid = await getCid(key);
    if (!cid) {
      console.error("No se obtuvo CID para", key);
      return send(res, 500, { error: "no_cid" });
    }

    send(res, 200, {
      url: `https://ipfs.filebase.io/ipfs/${cid}?filename=${encodeURIComponent(safeName)}`,
      name: safeName
    });
  } catch (e) {
    console.error("Error al subir:", e.name, e.message);
    if (e.message === "too_large") return send(res, 413, { error: "too_large" });
    send(res, 500, { error: "server_error", detail: e.message });
  }
}

// Convierte una hora de Firestore (Timestamp o número) a milisegundos
function toMillis(value) {
  if (value && typeof value.toMillis === "function") return value.toMillis();
  if (typeof value === "number") return value;
  return 0;
}

// Notificaciones: cuando cambia un chat con un mensaje nuevo, avisa a la otra persona
let lastTimes = {};
let firstSnapshot = true;

db.collection("chats").onSnapshot((snap) => {
  if (firstSnapshot) {
    snap.docs.forEach((d) => { lastTimes[d.id] = toMillis(d.get("lastTime")); });
    firstSnapshot = false;
    return;
  }

  snap.docChanges().forEach(async (change) => {
    if (change.type === "removed") return;
    const d = change.doc;
    const time = toMillis(d.get("lastTime"));
    const previous = lastTimes[d.id] || 0;
    lastTimes[d.id] = time;
    if (time <= previous) return;

    const from = d.get("lastFrom");
    const participants = d.get("participants") || [];
    const recipient = participants.find((p) => p !== from);
    if (!from || !recipient) return;

    try {
      const deviceDoc = await db.collection("users").doc(recipient)
        .collection("private").doc("device").get();
      const token = deviceDoc.exists ? deviceDoc.get("fcmToken") : null;
      if (!token) return;

      const sender = await db.collection("users").doc(from).get();
      const name = sender.get("name") || "Spark";

      await messaging.send({
        token,
        notification: { title: name, body: d.get("lastText") || "" },
        data: { chatWith: from },
        android: { notification: { channelId: "spark_messages" } }
      });
    } catch (e) {
      console.error("Error al notificar:", e.message);
    }
  });
});

const server = http.createServer((req, res) => {
  if (req.method === "POST" && req.url === "/upload") {
    return handleUpload(req, res);
  }
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Spark server OK");
});

server.listen(process.env.PORT || 3000, () => {
  console.log("Spark server en marcha");
});
