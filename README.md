# Derrape Total 3D

Juego de karts 3D en el navegador (Three.js r160, sin build) con modo online.

- `public/` — el juego (HTML, CSS, módulos JS y Three.js local en `public/vendor/three`).
- `server.js` — servidor Node sin dependencias: sirve `public/` y un relé de salas por WebSocket en `/ws` para el modo online.

## Ejecutar en local
```
node server.js
```
y abre http://localhost:10000

## Desplegar en Render
1. Sube esta carpeta a un repositorio de GitHub.
2. En Render: **New → Blueprint** y elige el repositorio (usa `render.yaml`),
   o **New → Web Service** con: Runtime *Node*, Build command `echo ok`, Start command `node server.js`.
3. Abre la URL `https://<tu-servicio>.onrender.com`.

En el plan gratuito el servicio se duerme tras ~15 min sin visitas y tarda un poco en despertar.
