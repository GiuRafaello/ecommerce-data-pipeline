from fastapi import FastAPI, Query
from datetime import datetime
import random

app = FastAPI(title="Mock Meta Ads API")

CAMPAIGNS = [
    {"campaign_id": "camp_001", "campaign_name": "Promo Verao - Eletronicos", "objective": "CONVERSIONS", "channel": "paid_social"},
    {"campaign_id": "camp_002", "campaign_name": "Remarketing - Carrinho Abandonado", "objective": "CONVERSIONS", "channel": "paid_social"},
    {"campaign_id": "camp_003", "campaign_name": "Awareness - Nova Colecao", "objective": "AWARENESS", "channel": "paid_social"},
    {"campaign_id": "camp_004", "campaign_name": "Black Friday - Geral", "objective": "CONVERSIONS", "channel": "paid_social"},
]


def generate_insights_for_date(target_date: datetime.date):
    rng = random.Random(target_date.isoformat())
    insights = []
    for campaign in CAMPAIGNS:
        impressions = rng.randint(2000, 20000)
        ctr = rng.uniform(0.01, 0.04)
        clicks = int(impressions * ctr)
        cpc = rng.uniform(0.8, 3.5)
        spend = round(clicks * cpc, 2)
        conv_rate = rng.uniform(0.02, 0.08)
        conversions = int(clicks * conv_rate)

        insights.append({
            "campaign_id": campaign["campaign_id"],
            "campaign_name": campaign["campaign_name"],
            "date": target_date.isoformat(),
            "impressions": impressions,
            "clicks": clicks,
            "spend": spend,
            "conversions": conversions,
        })
    return insights


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/campaigns")
def get_campaigns():
    return CAMPAIGNS


@app.get("/insights")
def get_insights(date: str = Query(..., description="Data no formato YYYY-MM-DD")):
    target_date = datetime.strptime(date, "%Y-%m-%d").date()
    return generate_insights_for_date(target_date)