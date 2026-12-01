"""Producteur Kafka : publie des événements de commande Olist (au moment de la validation).

Principes
- Un événement = une commande, publié à l'instant de la validation (order_approved_at).
- Aucune information postérieure (livraison réelle, avis, statut final) n'est publiée.
- Clé Kafka = order_id  -> toutes les versions d'une commande vont dans la même partition.
- `source` distingue les observations réelles (olist_historical) des événements simulés
  (synthetic_duplicate / synthetic_invalid, utilisés uniquement pour tester dédoublonnage et rejet).

Usage (depuis l'hôte, Kafka exposé sur localhost:29092) :
  python producer/producer.py --data-dir data/olist --limit 5000 --rate 200
  python producer/producer.py --data-dir data/olist --since 2018-06-01 --limit 2000 --rate 50 \
      --dup-rate 0.02 --invalid-rate 0.01
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer


def build_events(data_dir: Path, since: str | None, limit: int | None, seed: int) -> pd.DataFrame:
    d = data_dir
    orders = pd.read_csv(d / "olist_orders_dataset.csv", parse_dates=[
        "order_purchase_timestamp", "order_approved_at", "order_estimated_delivery_date"])
    items = pd.read_csv(d / "olist_order_items_dataset.csv")
    cust = pd.read_csv(d / "olist_customers_dataset.csv")
    sell = pd.read_csv(d / "olist_sellers_dataset.csv")
    prod = pd.read_csv(d / "olist_products_dataset.csv")

    # Granularité commande : agrégation des articles (règles documentées dans le rapport)
    it = items.merge(prod, on="product_id", how="left").merge(sell, on="seller_id", how="left")
    it["volume_cm3"] = it.product_length_cm * it.product_height_cm * it.product_width_cm
    agg = it.groupby("order_id").agg(
        n_items=("order_item_id", "count"),
        n_sellers=("seller_id", "nunique"),
        total_price=("price", "sum"),
        total_freight=("freight_value", "sum"),
        total_weight_g=("product_weight_g", "sum"),
        total_volume_cm3=("volume_cm3", "sum"),
        main_category=("product_category_name", lambda s: s.mode().iat[0] if s.notna().any() else None),
        seller_state=("seller_state", lambda s: s.mode().iat[0] if s.notna().any() else None),
        seller_zip_prefix=("seller_zip_code_prefix", "first"),
    ).reset_index()

    df = (orders.merge(cust[["customer_id", "customer_state", "customer_zip_code_prefix"]], on="customer_id", how="left")
                .merge(agg, on="order_id", how="inner"))
    df = df[df.order_approved_at.notna()].sort_values("order_approved_at")
    if since:
        df = df[df.order_approved_at >= pd.Timestamp(since)]
    if limit:
        df = df.head(limit)
    return df.reset_index(drop=True)


def to_event(row: pd.Series, source: str) -> dict:
    def ts(x):
        return None if pd.isna(x) else x.strftime("%Y-%m-%dT%H:%M:%S")
    def num(x):
        return None if pd.isna(x) else float(x)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "order_approved",
        "source": source,
        "order_id": row.order_id,
        "customer_id": row.customer_id,
        "customer_state": row.customer_state,
        "customer_zip_prefix": None if pd.isna(row.customer_zip_code_prefix) else int(row.customer_zip_code_prefix),
        "seller_state": row.seller_state,
        "seller_zip_prefix": None if pd.isna(row.seller_zip_prefix) else int(row.seller_zip_prefix),
        "main_category": row.main_category,
        "n_items": int(row.n_items),
        "n_sellers": int(row.n_sellers),
        "total_price": num(row.total_price),
        "total_freight": num(row.total_freight),
        "total_weight_g": num(row.total_weight_g),
        "total_volume_cm3": num(row.total_volume_cm3),
        "order_purchase_timestamp": ts(row.order_purchase_timestamp),
        "order_approved_at": ts(row.order_approved_at),
        "order_estimated_delivery_date": ts(row.order_estimated_delivery_date),
        "produced_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="data/olist")
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--topic", default="orders.events")
    ap.add_argument("--limit", type=int, default=1000, help="nombre de commandes à publier")
    ap.add_argument("--since", default=None, help="ne publier que les commandes validées après cette date (YYYY-MM-DD)")
    ap.add_argument("--rate", type=float, default=100, help="événements par seconde (0 = max)")
    ap.add_argument("--dup-rate", type=float, default=0.0, help="part de doublons simulés (test de dédoublonnage)")
    ap.add_argument("--invalid-rate", type=float, default=0.0, help="part de messages invalides simulés")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()

    random.seed(a.seed)
    df = build_events(Path(a.data_dir), a.since, a.limit, a.seed)
    print(f"{len(df)} commandes prêtes à être publiées sur '{a.topic}'")

    p = Producer({"bootstrap.servers": a.bootstrap, "enable.idempotence": True, "linger.ms": 20})
    sent = {"olist_historical": 0, "synthetic_duplicate": 0, "synthetic_invalid": 0}

    def cb(err, msg):
        if err:
            print("ERREUR livraison :", err)

    def send(key, value: str, kind: str):
        p.produce(a.topic, key=key, value=value, callback=cb)
        sent[kind] += 1
        p.poll(0)

    delay = 1.0 / a.rate if a.rate > 0 else 0
    for _, row in df.iterrows():
        ev = to_event(row, "olist_historical")
        send(ev["order_id"], json.dumps(ev), "olist_historical")
        if random.random() < a.dup_rate:       # même order_id, nouvel event_id
            dup = dict(ev, event_id=str(uuid.uuid4()), source="synthetic_duplicate")
            send(dup["order_id"], json.dumps(dup), "synthetic_duplicate")
        if random.random() < a.invalid_rate:   # JSON cassé / champ clé absent
            bad = json.dumps(dict(ev, order_id=None, source="synthetic_invalid"))[:-5]
            send(ev["order_id"], bad, "synthetic_invalid")
        if delay:
            time.sleep(delay)

    p.flush()
    print("Terminé :", sent)


if __name__ == "__main__":
    main()
