const http = require("http");
const admin = require("firebase-admin");

// La clave se lee de una variable de entorno, no del código
const serviceAccount = JSON.parse(process.env.FIREBASE_KEY);
admin.initializeApp({ credential: admin.credential.cert(serviceAccount) });

const db = admin.firestore();
const messaging = admin.messaging();

// Render necesita un puerto abierto para mantener el servicio activo
http
  .createServer((req, res) => res.end("Spark server OK"))
  .listen(process.env.PORT || 3000);

let initialized = false;
const seen = new Map();

// La app guarda el token de cada teléfono en users/{uid}/private/device
async function tokenOf(uid) {
  const doc = await db
    .collection("users")
    .doc(uid)
    .collection("private")
    .doc("device")
    .get();
  return doc.exists ? doc.get("fcmToken") : null;
}

db.collection("chats").onSnapshot(
  (snap) => {
    // La primera vez solo guardo el estado actual, sin avisar de mensajes viejos
    if (!initialized) {
      snap.docs.forEach((d) => seen.set(d.id, d.get("lastTime") || 0));
      initialized = true;
      console.log("Listo, escuchando chats:", snap.size);
      return;
    }

    snap.docChanges().forEach(async (change) => {
      if (change.type === "removed") return;

      const data = change.doc.data();
      const lastTime = data.lastTime || 0;
      const lastFrom = data.lastFrom || "";
      const prev = seen.get(change.doc.id) || 0;
      seen.set(change.doc.id, Math.max(prev, lastTime));

      // Solo avisar de mensajes nuevos
      if (!lastFrom || lastTime <= prev) return;

      const recipient = (data.participants || []).find((u) => u !== lastFrom);
      if (!recipient) return;

      try {
        const token = await tokenOf(recipient);
        if (!token) return;

        const senderDoc = await db.collection("users").doc(lastFrom).get();
        const senderName =
          (senderDoc.exists && senderDoc.get("name")) || "Nuevo mensaje";

        // Solo "data", sin bloque "notification". Así la app siempre construye
        // el aviso, también con la app cerrada, y puede usar tus interruptores
        // de sonido y vibración.
        await messaging.send({
          token,
          data: {
            title: String(senderName),
            body: String(data.lastText || "Nuevo mensaje"),
            chatWith: String(lastFrom),
          },
          android: { priority: "high" },
        });
        console.log("Aviso enviado a", recipient);
      } catch (e) {
        console.error("Error al enviar aviso:", e.message);
      }
    });
  },
  (err) => console.error("Error al escuchar Firestore:", err.message)
);
