import pyodbc
from typing import TypedDict, Optional
from pydantic import BaseModel, Field
from langgraph.graph import StateGraph, END

# ==========================================
# 1. CONFIGURATION & SQL CONNECTION
# ==========================================
SERVER_NAME = "localhost"  # <-- Replace with your SSMS Server Name if different
DATABASE_NAME = "FamilyOffice_DealCenter"

def get_db_connection():
    conn_str = (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={SERVER_NAME};"
        f"DATABASE={DATABASE_NAME};"
        f"Trusted_Connection=yes;"
    )
    return pyodbc.connect(conn_str)

# ==========================================
# 2. DATA CONTRACT (Pydantic & Graph State)
# ==========================================
class DealEvaluation(BaseModel):
    company_name: str
    sector: str
    source_platform: str
    asking_valuation_usd: float
    ttm_revenue_usd: float
    ebitda_margin: float
    yoy_growth_pct: float
    ai_fit_score: int = Field(ge=0, le=100)
    fx_risk_flag: bool
    agent_status: str
    agent_executive_memo: str

class AgentState(TypedDict):
    raw_pitch: str
    source_platform: str
    mandate: dict
    current_usd_exposure_pct: float
    extracted_deal: Optional[dict]
    evaluation: Optional[DealEvaluation]

# ==========================================
# 3. LANGGRAPH NODES (The Workers)
# ==========================================

def fetch_mandate_and_portfolio_node(state: AgentState):
    """Node 1: Reads Min-Woo's live rules and current USD exposure from SQL Server."""
    print("🔍 [Node 1] Fetching client mandate & portfolio exposure from SQL Server...")
    conn = get_db_connection()
    cursor = conn.cursor()
    
    # Fetch Mandate
    cursor.execute("SELECT TargetSectors, MinValuationUSD, MaxValuationUSD, MinEBITDAMargin, MaxUSDExposurePct FROM Dim_Client_Mandate WHERE ClientName = 'Min-Woo Kim'")
    row = cursor.fetchone()
    mandate = {
        "target_sectors": [s.strip() for s in row[0].split(",")],
        "min_val": float(row[1]),
        "max_val": float(row[2]),
        "min_ebitda": float(row[3]),
        "max_usd_pct": float(row[4])
    }
    
    # Calculate current USD exposure %
    cursor.execute("SELECT CurrencyCode, SUM(ValueUSD) FROM Fact_Current_Holdings GROUP BY CurrencyCode")
    holdings = dict(cursor.fetchall())
    total_wealth = sum(float(v) for v in holdings.values())
    usd_wealth = float(holdings.get("USD", 0))
    usd_exposure_pct = (usd_wealth / total_wealth) * 100 if total_wealth > 0 else 0
    
    conn.close()
    print(f"   -> Current USD Exposure: {usd_exposure_pct:.2f}% (Limit: {mandate['max_usd_pct']}%)")
    return {"mandate": mandate, "current_usd_exposure_pct": usd_exposure_pct}

def parse_and_score_node(state: AgentState):
    """Node 2: Extracts structured metrics and scores the deal against the mandate."""
    print("🧠 [Node 2] Analyzing pitch text & calculating Fit Score...")
    # NOTE: In production (Step 4), Amazon Bedrock (Claude) parses raw unstructured text here.
    # For our local test prototype, we simulate the structured extraction from the pitch dict.
    deal = state["extracted_deal"]
    mandate = state["mandate"]
    
    score = 50
    reasons = []
    
    # Check Sector Fit
    if deal["sector"] in mandate["target_sectors"]:
        score += 20
        reasons.append(f"Matches core thesis ({deal['sector']}).")
    else:
        score -= 30
        reasons.append(f"Off-thesis sector ({deal['sector']}).")
        
    # Check Valuation Bounds
    if mandate["min_val"] <= deal["asking_valuation_usd"] <= mandate["max_val"]:
        score += 15
        reasons.append("Valuation fits target check size.")
    else:
        score -= 20
        reasons.append("Valuation outside mandate bounds.")
        
    # Check Profitability (EBITDA)
    if deal["ebitda_margin"] >= mandate["min_ebitda"]:
        score += 15
        reasons.append(f"Strong EBITDA margin ({deal['ebitda_margin']}%).")
    else:
        score -= 15
        reasons.append(f"EBITDA ({deal['ebitda_margin']}%) below {mandate['min_ebitda']}% threshold.")

    # Check FX Risk (Does adding a $50M USD deal breach the 65% USD limit?)
    fx_flag = (state["current_usd_exposure_pct"] + 3.0) > mandate["max_usd_pct"]
    if fx_flag:
        reasons.append("WARNING: Pushes USD exposure near/over 65% cap.")

    final_score = max(0, min(100, score))
    
    evaluation = DealEvaluation(
        company_name=deal["company_name"],
        sector=deal["sector"],
        source_platform=state["source_platform"],
        asking_valuation_usd=deal["asking_valuation_usd"],
        ttm_revenue_usd=deal["ttm_revenue_usd"],
        ebitda_margin=deal["ebitda_margin"],
        yoy_growth_pct=deal["yoy_growth_pct"],
        ai_fit_score=final_score,
        fx_risk_flag=fx_flag,
        agent_status="Pending Routing",
        agent_executive_memo=" ".join(reasons)
    )
    return {"evaluation": evaluation}

def route_deal_edge(state: AgentState):
    """Conditional Edge: Decides whether to escalate to Min-Woo or Auto-Reject."""
    eval_data = state["evaluation"]
    if eval_data.ai_fit_score >= 75:
        return "escalate_human"
    return "auto_reject"

def escalate_for_approval_node(state: AgentState):
    """Node 3a: Flags high-potential deals for Human-in-the-Loop review."""
    print("🚨 [Node 3a] High Fit Score! Flagging deal for Min-Woo Kim's approval...")
    eval_data = state["evaluation"]
    eval_data.agent_status = "Needs Human Approval"
    return {"evaluation": eval_data}

def auto_reject_node(state: AgentState):
    """Node 3b: Filters out noise so the billionaire never sees bad deals."""
    print("🗑️ [Node 3b] Deal failed mandate criteria. Auto-rejecting...")
    eval_data = state["evaluation"]
    eval_data.agent_status = "Auto-Rejected"
    return {"evaluation": eval_data}

def save_to_sql_node(state: AgentState):
    """Node 4: Writes the final audited decision into SQL Server for Power BI."""
    print("💾 [Node 4] Writing audited deal record to SQL Server...")
    e = state["evaluation"]
    conn = get_db_connection()
    cursor = conn.cursor()
    
    query = """
    INSERT INTO Fact_Deal_Pipeline (
        CompanyName, Sector, SourcePlatform, AskingValuationUSD, TTMRenvenueUSD,
        EBITDAMargin, YoYGrowthPct, AI_FitScore, FX_RiskFlag, AgentStatus, AgentExecutiveMemo
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """
    cursor.execute(query, (
        e.company_name, e.sector, e.source_platform, e.asking_valuation_usd,
        e.ttm_revenue_usd, e.ebitda_margin, e.yoy_growth_pct, e.ai_fit_score,
        1 if e.fx_risk_flag else 0, e.agent_status, e.agent_executive_memo
    ))
    conn.commit()
    conn.close()
    print(f"✅ Saved '{e.company_name}' -> Status: {e.agent_status} (Score: {e.ai_fit_score}/100)\n")
    return state

# ==========================================
# 4. COMPILE THE LANGGRAPH WORKFLOW
# ==========================================
workflow = StateGraph(AgentState)

workflow.add_node("fetch_mandate", fetch_mandate_and_portfolio_node)
workflow.add_node("parse_and_score", parse_and_score_node)
workflow.add_node("escalate_human", escalate_for_approval_node)
workflow.add_node("auto_reject", auto_reject_node)
workflow.add_node("save_sql", save_to_sql_node)

workflow.set_entry_point("fetch_mandate")
workflow.add_edge("fetch_mandate", "parse_and_score")

# Conditional Routing
workflow.add_conditional_edges(
    "parse_and_score",
    route_deal_edge,
    {
        "escalate_human": "escalate_human",
        "auto_reject": "auto_reject"
    }
)

workflow.add_edge("escalate_human", "save_sql")
workflow.add_edge("auto_reject", "save_sql")
workflow.add_edge("save_sql", END)

app = workflow.compile()

# ==========================================
# 5. RUN TEST SIMULATION (2 Mock Deals)
# ==========================================
if __name__ == "__main__":
    mock_deals = [
        {
            "source": "Off-Market Seoul Broker",
            "data": {
                "company_name": "K-Pixel Interactive",
                "sector": "Gaming",
                "asking_valuation_usd": 120000000.00,
                "ttm_revenue_usd": 35000000.00,
                "ebitda_margin": 24.5,
                "yoy_growth_pct": 68.0
            }
        },
        {
            "source": "Global Startup Feed",
            "data": {
                "company_name": "EuroLuxury Retail Group",
                "sector": "Fashion E-Commerce",
                "asking_valuation_usd": 310000000.00,
                "ttm_revenue_usd": 90000000.00,
                "ebitda_margin": 6.2,
                "yoy_growth_pct": 12.0
            }
        }
    ]

    for item in mock_deals:
        app.invoke({
            "raw_pitch": "Simulated pitch text",
            "source_platform": item["source"],
            "extracted_deal": item["data"]
        })
