"""
F5 — Google Calendar Sync (booking-atendente)
Espelha reservas do Supabase no Google Calendar "Reserva Alpes".

Fonte de verdade: Supabase `reservations`. Sync unidirecional.
Roda como Cloud Run Job (Scheduler 1h). Idempotente via calendar_event_id / faxina_event_id.

Lógica (ver docs/SPEC_calendar_sync_v2.json):
  B0 - cross-check iCal (janela 7 dias): UID sumiu do feed => cancela no Supabase.
       Fonte de verdade do cancelamento, independente do WF01/WF02.
  B1 - create/update eventos de reserva Booking (active). Bloco all-day até o dia do checkout.
  B2 - delete eventos de reservas canceladas
  B3 - create/update 1 faxina (all-day) por reserva, no dia do checkout
  B4 - delete faxinas de reservas não mais ativas
  B5 - Fontes iCal isoladas (5 Airbnb + 1 Booking-Chalé): Reserved+Not available como
       ocupação, dedup contra Booking-Supabase, ignora bloqueio sazonal >30d, idempotência
       stateless via event id + extendedProperties. Não toca Supabase. Título "Cabana — Origem".

Auth:
  Google Calendar - service account key (proven path), scope calendar.
  Supabase        - anon key via REST (RLS permissivo p/ anon).

Env vars:
  GOOGLE_APPLICATION_CREDENTIALS - path do JSON da SA
  GOOGLE_CALENDAR_ID             - id do calendário Reserva Alpes
  SUPABASE_URL                   - https://sgshooquxluprjdeaciz.supabase.co
  SUPABASE_ANON_KEY              - anon JWT
  ICAL_TOKEN_ARAUCARIA           - token iCal Booking por cabana
  ICAL_TOKEN_XAXIM
  ICAL_TOKEN_BROMELIA
  ICAL_TOKEN_ERVA_MATE
  DRY_RUN                        - "1" => não escreve nada (log apenas)
"""
import os
import sys
import json
import hashlib
from datetime import datetime, timedelta, timezone

import requests
from google.oauth2 import service_account
from google.auth.transport.requests import Request as GoogleAuthRequest

# ---------------------------------------------------------------- config

CABIN_DISPLAY = {
    "araucaria": "Araucária",
    "xaxim": "Xaxim",
    "bromelia": "Bromélia",
    "erva-mate": "Erva-Mate",
    "chale-alpes": "Chalé dos Alpes",  # só no Airbnb
}
CABIN_COLOR = {
    "araucaria": "7",   # Peacock
    "xaxim": "6",       # Tangerine
    "bromelia": "11",   # Tomato
    "erva-mate": "10",  # Basil
    "chale-alpes": "9", # Blueberry (só Airbnb)
}
FAXINA_COLOR = "8"      # Graphite

CAL_SCOPE = "https://www.googleapis.com/auth/calendar"
BRT = timezone(timedelta(hours=-3))

# Eventos all-day (blocos de dia inteiro, estilo iCal/Airbnb):
#   reserva cobre as noites (checkin -> checkout exclusive);
#   faxina = 1 dia no dia do checkout.

# Janela crítica: B0 reconcilia cancelamentos via iCal só para check-ins até aqui.
FAXINA_WINDOW_DAYS = 7

# slug do banco -> env var do token iCal (note erva-mate -> ERVA_MATE)
ICAL_TOKEN_ENV = {
    "araucaria": "ICAL_TOKEN_ARAUCARIA",
    "xaxim": "ICAL_TOKEN_XAXIM",
    "bromelia": "ICAL_TOKEN_BROMELIA",
    "erva-mate": "ICAL_TOKEN_ERVA_MATE",
}
ICAL_BASE = "https://ical.booking.com/v1/export"

# Fontes iCal ISOLADAS (ocupação sem nome de hóspede): (listing, origem, env_var_com_URL).
# 'origem' vai no título do evento (ex: "Xaxim — Airbnb", "Chalé dos Alpes — Booking").
# O Chalé tem fonte Booking própria pq o Airbnb não re-exporta reservas importadas no iCal.
ICAL_EXTRA_SOURCES = [
    ("araucaria", "Airbnb", "AIRBNB_ICAL_ARAUCARIA"),
    ("bromelia", "Airbnb", "AIRBNB_ICAL_BROMELIA"),
    ("erva-mate", "Airbnb", "AIRBNB_ICAL_ERVA_MATE"),
    ("xaxim", "Airbnb", "AIRBNB_ICAL_XAXIM"),
    ("chale-alpes", "Airbnb", "AIRBNB_ICAL_CHALE_ALPES"),
    ("chale-alpes", "Booking", "BOOKING_ICAL_CHALE_ALPES"),
]

DRY_RUN = os.environ.get("DRY_RUN") == "1"

GCAL_ID = os.environ["GOOGLE_CALENDAR_ID"]
SUPA_URL = os.environ["SUPABASE_URL"].rstrip("/")
SUPA_KEY = os.environ["SUPABASE_ANON_KEY"]


# ---------------------------------------------------------------- helpers

def log(*a):
    print(*a, flush=True)


def cabin_name(cabin):
    return CABIN_DISPLAY.get(cabin, cabin)


def event_title(res):
    # Cabana primeiro, depois o hóspede (ex: "Xaxim — Lucas Reis").
    name = res.get("guest_name") or "Hóspede"
    return f"{cabin_name(res['cabin'])} — {name}"


def faxina_title(cabin):
    return f"🧹 Faxina — {cabin_name(cabin)}"


def all_day(date_str):
    """Objeto start/end de evento all-day (bloco de dia inteiro, estilo iCal)."""
    return {"date": date_str}


def plus_one_day(date_str):
    d = datetime.strptime(date_str, "%Y-%m-%d").date()
    return (d + timedelta(days=1)).isoformat()


def ical_date(raw):
    """20260808 -> 2026-08-08."""
    return f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"


def parse_ical_events(text):
    """Lista de {uid, checkin, checkout, summary} a partir de um feed iCal (VEVENTs all-day)."""
    events = []
    cur = None
    for line in text.splitlines():
        line = line.strip()
        if line == "BEGIN:VEVENT":
            cur = {}
        elif line == "END:VEVENT":
            if cur and cur.get("uid") and cur.get("dtstart") and cur.get("dtend"):
                events.append({
                    "uid": cur["uid"],
                    "checkin": ical_date(cur["dtstart"]),
                    "checkout": ical_date(cur["dtend"]),  # DTEND = dia do checkout
                    "summary": cur.get("summary", ""),
                })
            cur = None
        elif cur is not None:
            if line.startswith("UID:"):
                cur["uid"] = line[4:].strip()
            elif line.startswith("DTSTART"):
                cur["dtstart"] = line.split(":")[-1].strip()
            elif line.startswith("DTEND"):
                cur["dtend"] = line.split(":")[-1].strip()
            elif line.startswith("SUMMARY:"):
                cur["summary"] = line[8:].strip()
    return events


def airbnb_event_id(listing, uid, prefix="airbnb"):
    """ID determinístico e válido (base32hex: 0-9a-v) p/ idempotência sem armazenar estado."""
    h = hashlib.sha1(f"{listing}|{uid}".encode()).hexdigest()  # 0-9a-f
    return f"{prefix}{h}"


# ---------------------------------------------------------------- google calendar

class GCal:
    BASE = "https://www.googleapis.com/calendar/v3"

    def __init__(self):
        # Cloud Run injeta a key como env var JSON; local usa arquivo.
        key_json = os.environ.get("GOOGLE_SA_KEY_JSON")
        if key_json:
            info = json.loads(key_json)
            creds = service_account.Credentials.from_service_account_info(
                info, scopes=[CAL_SCOPE]
            )
        else:
            creds = service_account.Credentials.from_service_account_file(
                os.environ["GOOGLE_APPLICATION_CREDENTIALS"], scopes=[CAL_SCOPE]
            )
        creds.refresh(GoogleAuthRequest())
        self._creds = creds

    def _headers(self):
        if not self._creds.valid:
            self._creds.refresh(GoogleAuthRequest())
        return {
            "Authorization": f"Bearer {self._creds.token}",
            "Content-Type": "application/json",
        }

    def _events_url(self, event_id=None):
        base = f"{self.BASE}/calendars/{GCAL_ID}/events"
        return f"{base}/{event_id}" if event_id else base

    def create(self, summary, start_obj, end_obj, color_id):
        body = {"summary": summary, "start": start_obj, "end": end_obj, "colorId": color_id}
        if DRY_RUN:
            log(f"  [DRY] CREATE '{summary}' {start_obj.get('date')}..{end_obj.get('date')} color={color_id}")
            return f"dry-{start_obj.get('date')}-{summary[:8]}"
        r = requests.post(self._events_url(), headers=self._headers(),
                          data=json.dumps(body), timeout=30)
        r.raise_for_status()
        return r.json()["id"]

    def update(self, event_id, summary, start_obj, end_obj, color_id):
        """Returns 'updated' | 'missing' (404). Sobrescreve formato antigo se preciso."""
        body = {"summary": summary, "start": start_obj, "end": end_obj, "colorId": color_id}
        if DRY_RUN:
            log(f"  [DRY] UPDATE {event_id} '{summary}' {start_obj.get('date')}..{end_obj.get('date')}")
            return "updated"
        r = requests.put(self._events_url(event_id), headers=self._headers(),
                         data=json.dumps(body), timeout=30)
        if r.status_code == 404 or r.status_code == 410:
            return "missing"
        r.raise_for_status()
        return "updated"

    def delete(self, event_id):
        """Returns 'deleted' | 'missing'."""
        if DRY_RUN:
            log(f"  [DRY] DELETE {event_id}")
            return "deleted"
        r = requests.delete(self._events_url(event_id), headers=self._headers(), timeout=30)
        if r.status_code in (404, 410):
            return "missing"
        r.raise_for_status()
        return "deleted"

    def upsert(self, event_id, summary, start_obj, end_obj, color_id, extended):
        """Cria-ou-atualiza um evento com ID fixo (idempotência sem estado externo).
        extended = dict gravado em extendedProperties.private (p/ listar/limpar depois)."""
        body = {"summary": summary, "start": start_obj, "end": end_obj,
                "colorId": color_id, "extendedProperties": {"private": extended}}
        if DRY_RUN:
            log(f"  [DRY] UPSERT {event_id} '{summary}' {start_obj.get('date')}..{end_obj.get('date')}")
            return
        r = requests.put(self._events_url(event_id), headers=self._headers(),
                         data=json.dumps(body), timeout=30)
        if r.status_code in (404, 410):
            body["id"] = event_id
            r = requests.post(self._events_url(), headers=self._headers(),
                              data=json.dumps(body), timeout=30)
        r.raise_for_status()

    def list_event_ids_by_source(self, source):
        """IDs de todos os eventos marcados extendedProperties.private.source=<source>."""
        ids = set()
        page = None
        while True:
            params = {"privateExtendedProperty": f"source={source}",
                      "maxResults": 250, "showDeleted": "false"}
            if page:
                params["pageToken"] = page
            r = requests.get(self._events_url(), headers=self._headers(), params=params, timeout=30)
            r.raise_for_status()
            d = r.json()
            for e in d.get("items", []):
                ids.add(e["id"])
            page = d.get("nextPageToken")
            if not page:
                break
        return ids


# ---------------------------------------------------------------- supabase

def supa_headers(extra=None):
    h = {
        "apikey": SUPA_KEY,
        "Authorization": f"Bearer {SUPA_KEY}",
        "Content-Type": "application/json",
    }
    if extra:
        h.update(extra)
    return h


def supa_get(params):
    r = requests.get(f"{SUPA_URL}/rest/v1/reservations",
                     headers=supa_headers(), params=params, timeout=30)
    r.raise_for_status()
    return r.json()


def supa_patch(res_id, body):
    if DRY_RUN:
        log(f"  [DRY] PATCH id={res_id} {body}")
        return
    r = requests.patch(
        f"{SUPA_URL}/rest/v1/reservations",
        headers=supa_headers({"Prefer": "return=minimal"}),
        params={"id": f"eq.{res_id}"},
        data=json.dumps(body), timeout=30,
    )
    r.raise_for_status()


# ---------------------------------------------------------------- iCal (B0)

def fetch_ical_uids(cabin):
    """Set de UIDs presentes no feed iCal da cabana. None se token ausente/erro de rede."""
    env = ICAL_TOKEN_ENV.get(cabin)
    token = os.environ.get(env) if env else None
    if not token:
        log(f"  [B0] sem token iCal para {cabin} — pulando")
        return None
    try:
        r = requests.get(ICAL_BASE, params={"t": token}, timeout=30)
        r.raise_for_status()
    except requests.RequestException as e:
        log(f"  [B0] erro ao baixar iCal {cabin}: {e} — pulando (fail-safe)")
        return None
    uids = set()
    for line in r.text.splitlines():
        line = line.strip()
        if line.startswith("UID:"):
            uids.add(line[4:].strip())
    return uids


def b0_ical_reconcile(active_window):
    """
    Para reservas active com check-in na janela de 7 dias: se o UID sumiu do
    feed iCal da cabana, a reserva foi cancelada -> marca cancelled no Supabase.
    Os branches B2/B4 (rodando depois, sobre dados já reconciliados) deletam os eventos.

    Conservador: só age na AUSÊNCIA total do UID. Booking reutiliza UID em
    cancel+rebooking — UID presente (mesmo com dados diferentes) NÃO é cancelamento.
    Se o iCal falhar (None), não cancela nada (fail-safe: não remove evento por erro de rede).
    """
    log(f"[B0] iCal cross-check — {len(active_window)} reservas active na janela {FAXINA_WINDOW_DAYS}d")
    uids_by_cabin = {}
    cancelled_ids = []
    for res in active_window:
        cabin = res["cabin"]
        if cabin not in uids_by_cabin:
            uids_by_cabin[cabin] = fetch_ical_uids(cabin)
        feed = uids_by_cabin[cabin]
        if feed is None:
            continue  # fail-safe: sem feed confiável, não mexe
        uid = res.get("booking_reservation_id")
        if uid and uid not in feed:
            supa_patch(res["id"], {"status": "cancelled"})
            cancelled_ids.append(res["id"])
            log(f"  ! cancelamento detectado via iCal: {cabin_name(cabin)} "
                f"{res['checkin_date']} ({res.get('guest_name') or 'sem nome'}) -> cancelled")
    if not cancelled_ids:
        log("  = nenhum cancelamento novo detectado na janela")
    return cancelled_ids


# ---------------------------------------------------------------- branches

def b1_create_update(gcal, active):
    log(f"[B1] create/update — {len(active)} reservas ativas")
    for res in active:
        title = event_title(res)
        # Reserva: bloco all-day do check-in ATÉ o dia do check-out inclusive
        # (end exclusive = checkout+1). Assim a barra alcança o dia da saída,
        # deixando claro p/ a faxina que o checkout é nesse dia.
        start = all_day(res["checkin_date"])
        end = all_day(plus_one_day(res["checkout_date"]))
        color = CABIN_COLOR.get(res["cabin"], "1")
        evid = res.get("calendar_event_id")

        if not evid:
            new_id = gcal.create(title, start, end, color)
            supa_patch(res["id"], {"calendar_event_id": new_id})
            log(f"  + criado: {title} [{res['checkin_date']}->{res['checkout_date']}]")
        else:
            status = gcal.update(evid, title, start, end, color)
            if status == "missing":
                new_id = gcal.create(title, start, end, color)
                supa_patch(res["id"], {"calendar_event_id": new_id})
                log(f"  ~ recriado (404): {title}")
            else:
                log(f"  = atualizado: {title}")


def b2_cancel_cleanup(gcal, cancelled):
    log(f"[B2] cancel cleanup — {len(cancelled)} canceladas com evento")
    for res in cancelled:
        evid = res.get("calendar_event_id")
        if not evid:
            continue
        gcal.delete(evid)
        supa_patch(res["id"], {"calendar_event_id": None})
        log(f"  - deletado evento de reserva cancelada ({cabin_name(res['cabin'])} {res['checkin_date']})")


def b3_faxina_create(gcal, active):
    """Cada reserva active gera uma faxina no dia do seu checkout (12h-16h)."""
    log(f"[B3] faxina create/update — 1 faxina por checkout de {len(active)} reservas")
    for res in active:
        day = res["checkout_date"]
        # Faxina = bloco all-day de 1 dia, no dia da saída.
        fx_start = all_day(day)
        fx_end = all_day(plus_one_day(day))
        title = faxina_title(res["cabin"])
        evid = res.get("faxina_event_id")

        if not evid:
            fx_id = gcal.create(title, fx_start, fx_end, FAXINA_COLOR)
            supa_patch(res["id"], {"faxina_event_id": fx_id})
            log(f"  + faxina criada: {cabin_name(res['cabin'])} {day} (saída de {res.get('guest_name') or 'Hóspede'})")
        else:
            status = gcal.update(evid, title, fx_start, fx_end, FAXINA_COLOR)
            if status == "missing":
                fx_id = gcal.create(title, fx_start, fx_end, FAXINA_COLOR)
                supa_patch(res["id"], {"faxina_event_id": fx_id})
                log(f"  ~ faxina recriada (404): {cabin_name(res['cabin'])} {day}")
            else:
                log(f"  = faxina atualizada: {cabin_name(res['cabin'])} {day}")


def b4_faxina_cleanup(gcal, active, faxina_rows):
    """Remove faxina de reserva que não está mais active (cancelada ou checkout passado)."""
    valid_ids = {r["id"] for r in active}
    log(f"[B4] faxina cleanup — {len(faxina_rows)} reservas com faxina_event_id")
    for res in faxina_rows:
        if res["id"] in valid_ids:
            continue
        evid = res.get("faxina_event_id")
        if not evid:
            continue
        gcal.delete(evid)
        supa_patch(res["id"], {"faxina_event_id": None})
        log(f"  - faxina removida: {cabin_name(res['cabin'])} {res['checkout_date']} (reserva não mais ativa)")


# ---------------------------------------------------------------- B5 Airbnb (isolado)

def fetch_ical_url(url, name):
    """Eventos de uma URL iCal. None se erro de rede (fail-safe)."""
    try:
        r = requests.get(url, timeout=30)
        r.raise_for_status()
    except requests.RequestException as e:
        log(f"  [B5] erro iCal {name}: {e} — pulando (fail-safe)")
        return None
    return parse_ical_events(r.text)


def b5_airbnb_sync(gcal, active):
    """
    Sincroniza fontes iCal ISOLADAS (Airbnb dos 5 listings + Booking do Chalé).
    - Trata 'Reserved' E 'Not available'/'CLOSED' como ocupação (= reserva c/ faxina).
    - Double-check contra o Booking-Supabase: pula evento cuja (cabin,checkin,checkout)
      já existe como reserva active (evita duplicar).
    - Ignora bloqueio sazonal (não-reserva com > 30 dias).
    - Idempotência stateless: event id determinístico + extendedProperties.source=airbnb.
    - Cleanup: eventos source=airbnb que sumiram dos feeds são deletados.
    Não escreve no Supabase nem afeta WF01/WF02.
    """
    booking_keys = {(r["cabin"], r["checkin_date"], r["checkout_date"]) for r in active}
    desired = set()
    feed_ok = False

    log("[B5] Airbnb/iCal sync — fontes isoladas")
    for listing, origem, env in ICAL_EXTRA_SOURCES:
        url = os.environ.get(env)
        if not url:
            continue
        evs = fetch_ical_url(url, f"{listing}/{origem}")
        if evs is None:
            continue  # fail-safe: não limpa nada se um feed falhou
        feed_ok = True
        for ev in evs:
            ci, co = ev["checkin"], ev["checkout"]
            # Bloqueio sazonal: ocupação não-"Reserved" com > 30 dias não é reserva, ignora.
            is_reserved = ev["summary"].strip().lower().startswith("reserved")
            if not is_reserved:
                nights = (datetime.strptime(co, "%Y-%m-%d").date()
                          - datetime.strptime(ci, "%Y-%m-%d").date()).days
                if nights > 30:
                    log(f"  = bloqueio sazonal ignorado: {cabin_name(listing)} {ci}->{co} ({nights}d)")
                    continue
            if (listing, ci, co) in booking_keys:
                log(f"  = dedup (já no Booking): {cabin_name(listing)} {ci}->{co}")
                continue
            eid = airbnb_event_id(listing, ev["uid"])
            fid = airbnb_event_id(listing, ev["uid"], prefix="airbnbf")
            title = f"{cabin_name(listing)} — {origem}"
            color = CABIN_COLOR.get(listing, "9")
            ext = {"source": "airbnb", "uid": ev["uid"], "listing": listing, "origem": origem}
            # Reserva: barra do checkin até o dia do checkout (end exclusive = checkout+1)
            gcal.upsert(eid, title, all_day(ci), all_day(plus_one_day(co)), color, ext)
            # Faxina no dia do checkout
            gcal.upsert(fid, faxina_title(listing), all_day(co), all_day(plus_one_day(co)), FAXINA_COLOR, ext)
            desired.add(eid)
            desired.add(fid)
            log(f"  + {origem}: {cabin_name(listing)} {ci}->{co} (+faxina {co})")

    # Cleanup: só roda se ao menos um feed veio OK (evita apagar tudo por falha geral de rede)
    if feed_ok and not DRY_RUN:
        existing = gcal.list_event_ids_by_source("airbnb")
        for old in existing - desired:
            gcal.delete(old)
            log(f"  - airbnb removido (sumiu do feed): {old}")
    elif feed_ok and DRY_RUN:
        existing = gcal.list_event_ids_by_source("airbnb")
        stale = existing - desired
        if stale:
            log(f"  [DRY] removeria {len(stale)} eventos airbnb obsoletos")


# ---------------------------------------------------------------- main

def main():
    today_d = datetime.now(BRT).date()
    today = today_d.isoformat()
    window_end = (today_d + timedelta(days=FAXINA_WINDOW_DAYS)).isoformat()
    log(f"=== Calendar Sync {'(DRY RUN) ' if DRY_RUN else ''}=== hoje={today}")

    sel = ("id,cabin,checkin_date,checkout_date,status,guest_name,"
           "calendar_event_id,faxina_event_id,booking_reservation_id")

    # B0 PRIMEIRO: reconcilia cancelamentos na janela crítica via iCal,
    # para que os arrays abaixo já reflitam o status correto.
    # 'and' agrupa o range de checkin_date num único filtro PostgREST.
    active_window = supa_get({
        "status": "eq.active",
        "and": f"(checkin_date.gte.{today},checkin_date.lte.{window_end})",
        "select": sel,
    })
    b0_ical_reconcile(active_window)

    # Agora busca os arrays já reconciliados
    active = supa_get({
        "status": "eq.active",
        "checkout_date": f"gte.{today}",
        "select": sel,
        "order": "cabin.asc,checkin_date.asc",
    })
    cancelled = supa_get({
        "status": "eq.cancelled",
        "calendar_event_id": "not.is.null",
        "select": sel,
    })
    faxina_rows = supa_get({
        "faxina_event_id": "not.is.null",
        "select": sel,
    })

    gcal = GCal()

    b1_create_update(gcal, active)
    b2_cancel_cleanup(gcal, cancelled)
    b3_faxina_create(gcal, active)
    b4_faxina_cleanup(gcal, active, faxina_rows)
    b5_airbnb_sync(gcal, active)

    log("=== Sync concluído ===")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log(f"ERRO FATAL: {type(e).__name__}: {e}")
        sys.exit(1)
