# Instrucciones para agentes (Cursor)

Antes de cambiar código o proponer reglas:

1. Leer `README.md` completo (fuente de verdad del piloto HYNET → HYBRAIN).
2. Respetar la sección **Decisiones de negocio ya tomadas** (incluye ventanas horarias y cierre JSONL).
3. No tocar `.env` ni pegar secretos en chats/commits.
4. Trabajar en español con el usuario; mensajes de commit en inglés si pide commit.
5. Archivo principal: `hynet_alarm_ingestion.py`. Sitios: `SITIOS.xlsx` en esta misma carpeta.
6. Dependencias: `pip install -r requirements.txt`.
7. Fuera de ventana horaria no cerrar incidentes confirmados ni crear OT nueva. A07 sí cierra a cualquier hora.
8. Al `normal` en JSONL: `requiere_ot=false`; borrar línea tras 15 min.

Si el usuario abre este proyecto en un PC nuevo, el primer paso operativo es instalar deps + configurar `.env` + correr `--loop`.
