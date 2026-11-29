# Allow imports when Airflow accidentally parses this file as a DAG
import sys
from pathlib import Path as _Path
_ROOT = _Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

"""
Rewards & Loyalty -- Gaming Operation (Spin the Wheel) engine.

Follows the Gaming Operation booklet / Master SOP:
  1. Check the selected transaction against the eligibility exclusions
     (Metabase query's `eligiblity` + booklet 2.1: transaction_classification
     ATM / P2P, card_product_id 3009 = mada) -> explain the actual reason.
  2. Eligible transaction -> GOC (Spin the Wheel attempt) status:
     CREDITED -> chance available, PLAYED -> used, EXPIRED -> unused 24h,
     none     -> missed chance: replacement via Loyalty Maker / Checker.
  3. Complaint type (Sprinklr L2 reason) decides PLAYED / CREDITED handling.
"""

from typing import Optional

from services.products.base import ProductEngine
from services.rules import load_static_rules, match_rule
from services.product_services import load_sql, run_query, as_flag, row_get

# ── Customer-facing reason for each exclusion (DRAFT wording) ────────────
# Keys are the exact `eligiblity` texts from the Metabase query, plus codes
# for the booklet-only exclusions. An unknown text matches no rule
# (escalated), so a new exclusion is never explained with the wrong reason.
EXCLUSION_REASONS = {
    "Financial Institutions - ATM payment not eligible for spin the wheel transaction":
        ("ATM and cash withdrawal transactions are not eligible",
         "عمليات الصراف الآلي والسحب النقدي غير مشمولة"),
    "Financial Institutions - Merchandise, Services, and Debt Repayment not eligible for spin the wheel transaction":
        ("payments to financial institutions are not eligible",
         "المدفوعات للمؤسسات المالية غير مشمولة"),
    "Brokers in securities, stocks, bonds, commodities, and mutual funds not eligible for spin the wheel transaction":
        ("investment and securities brokerage payments are not eligible",
         "مدفوعات الوساطة المالية والاستثمار غير مشمولة"),
    "Cryptocurrency platforms not eligible for spin the wheel transaction":
        ("cryptocurrency and currency exchange payments are not eligible",
         "مدفوعات العملات الرقمية وصرف العملات غير مشمولة"),
    "Digital Wallets & Banks not eligible for spin the wheel transaction":
        ("digital wallet and prepaid card top-ups are not eligible",
         "عمليات شحن المحافظ الرقمية والبطاقات مسبقة الدفع غير مشمولة"),
    "AWAED CO. not eligible for spin the wheel transaction":
        ("digital wallet and prepaid card top-ups are not eligible",
         "عمليات شحن المحافظ الرقمية والبطاقات مسبقة الدفع غير مشمولة"),
    "Buy Now Pay Later (BNPL) not eligible for spin the wheel transaction":
        ("Buy Now Pay Later payments are not eligible",
         "مدفوعات خدمات اشترِ الآن وادفع لاحقاً غير مشمولة"),
    "Ta3meed not eligible for spin the wheel transaction":
        ("professional services payments are not eligible",
         "مدفوعات الخدمات المهنية غير مشمولة"),
    "STAKE KSA not eligible for spin the wheel transaction":
        ("real estate payments are not eligible",
         "مدفوعات العقارات غير مشمولة"),
    "MY STC not eligible for spin the wheel transaction":
        ("telecommunication payments are not eligible",
         "مدفوعات خدمات الاتصالات غير مشمولة"),
    "Taxicabs and Limousines not eligible for spin the wheel transaction":
        ("taxi and limousine payments are not eligible",
         "مدفوعات سيارات الأجرة والليموزين غير مشمولة"),
    "Local Passenger Transport not eligible for spin the wheel transaction":
        ("local passenger transport payments are not eligible",
         "مدفوعات النقل المحلي للركاب غير مشمولة"),
    "MADA transactions not eligible":
        ("mada card transactions are not eligible",
         "عمليات بطاقة مدى غير مشمولة"),
    "MADA rush not eligible":
        ("mada card transactions are not eligible",
         "عمليات بطاقة مدى غير مشمولة"),
    "Card Transaction Minimum Cap not meet of 5 SAR":
        ("card transactions below SAR 5 are not eligible",
         "عمليات البطاقة الأقل من 5 ريال غير مشمولة"),
    "Cashin not eligible for spin the wheel transaction":
        ("wallet top-up transactions are not eligible",
         "عمليات شحن المحفظة غير مشمولة"),
    "P2P Transaction is Not eligible for Spin the Wheel":
        ("transfers between wallets are eligible only for the first transfer of SAR 5 or more to the same recipient",
         "التحويلات بين المحافظ مؤهلة فقط لأول تحويل بقيمة 5 ريال أو أكثر لنفس المستفيد"),
    "Remittance Transaction Not Eligible":
        ("the international transfer amount is below the minimum required",
         "مبلغ الحوالة الدولية أقل من الحد الأدنى المطلوب"),
    "Marketplace Transaction Not Eligible":
        ("marketplace purchases below SAR 25 are not eligible",
         "مشتريات المتجر الأقل من 25 ريال غير مشمولة"),
    "Musaned Transaction Minimum Cap not meet of either 500 SAR and/or first time in the transacted month":
        ("Musaned transfers are eligible only for the first transfer of SAR 500 or more in the month",
         "تحويلات مساند مؤهلة فقط لأول تحويل بقيمة 500 ريال أو أكثر خلال الشهر"),
    # Booklet 2.1 exclusions not covered by the query's CASE:
    "BOOKLET:CLASSIFICATION_ATM":
        ("ATM and cash withdrawal transactions are not eligible",
         "عمليات الصراف الآلي والسحب النقدي غير مشمولة"),
    "BOOKLET:CLASSIFICATION_P2P":
        ("transfers between wallets are not eligible",
         "التحويلات بين المحافظ غير مشمولة"),
    "BOOKLET:CARD_PRODUCT_MADA":
        ("mada card transactions are not eligible",
         "عمليات بطاقة مدى غير مشمولة"),
}

MADA_CARD_PRODUCT_ID = "3009"

# ── Complaint type from the Sprinklr / OCI L2 reason ─────────────────────
# Matched on lower-cased text (English and Arabic labels), so small wording
# differences between OCI and Sprinklr don't matter. Order matters:
# the more specific phrases come first.
COMPLAINT_TYPES = [
    ("NO_REWARD_AFTER_PLAY", ("did not get rewards after", "didn't get rewards after",
                              "لم تصل", "بعد التدوير")),
    ("CANNOT_SEE_REWARD",    ("cannot see reward", "can't see reward", "لا يوجد مكافات", "لا يوجد مكافآت")),
    ("CANNOT_PLAY",          ("cannot play", "can't play", "but cannot", "لم استطع", "لم أستطع")),
    ("NO_CHANCE",            ("did not get a spin", "didn't get a spin", "did not get spin",
                              "لم احصل", "لم أحصل")),
    ("OFFERS",               ("offer", "العروض")),
]


def complaint_type(*texts) -> str:
    text = " ".join(str(t or "") for t in texts).lower()
    for code, phrases in COMPLAINT_TYPES:
        if any(p.lower() in text for p in phrases):
            return code
    return "OTHER"


def exclusion_key(db_row: dict) -> Optional[str]:
    """The query's eligibility text, else a booklet-only exclusion code."""
    eligibility = row_get(db_row, "eligiblity", "eligibility")
    if eligibility:
        return eligibility
    classification = (row_get(db_row, "transaction_classification") or "").upper()
    if classification == "ATM":
        return "BOOKLET:CLASSIFICATION_ATM"
    if classification == "P2P":
        return "BOOKLET:CLASSIFICATION_P2P"
    card_product = row_get(db_row, "card_product_id")
    if card_product is not None and str(card_product).split(".")[0] == MADA_CARD_PRODUCT_ID:
        return "BOOKLET:CARD_PRODUCT_MADA"
    return None


def _sql_text(value) -> str:
    return str(value or "").strip().replace("\\", "\\\\").replace("'", "''")


class GamingEngine(ProductEngine):
    product_key = "gaming"
    warehouse_table = "loyalty_service_db.goc_attempt"

    def requires_transaction(self) -> bool:
        # No data -> no rule matches -> escalated for review (not an error).
        return False

    def fetch_transaction(self, crm_request: dict) -> Optional[dict]:
        txn_id = _sql_text(crm_request.get("TransactionID_c"))
        user_id = _sql_text(crm_request.get("BaraqInternalID_c"))
        if not txn_id:
            return None
        query = load_sql(self.product_key, "fetch_gaming_transaction.sql")
        rows = run_query(query, {"TransactionID_c": txn_id, "BaraqInternalID_c": user_id})
        return dict(rows[0]) if rows else None

    def build_row(self, crm_request: dict, db_row: dict) -> dict:
        db_row = db_row or {}
        key = exclusion_key(db_row)
        base_row = {
            "SrId": crm_request.get("SrId"),
            "SrNumber": crm_request.get("SrNumber"),
            "CreationDate": crm_request.get("CreationDate"),
            "ProblemDescription": crm_request.get("ProblemDescription"),
            "cleaned_description": crm_request.get("cleaned_description"),
            "sanitized_description": crm_request.get("sanitized_description"),
            "StatusTypeCdMeaning": crm_request.get("StatusTypeCdMeaning"),
            "StatusTypeCd": crm_request.get("StatusTypeCd"),
            "BaraqInternalID_c": crm_request.get("BaraqInternalID_c"),
            "QueueName": crm_request.get("QueueName"),
            "CategoryLevel1_c": crm_request.get("CategoryLevel1_c"),
            "CategoryLevel2_c": crm_request.get("CategoryLevel2_c"),
            "CategoryLevel3_c": crm_request.get("CategoryLevel3_c"),
            "TransactionID_c": crm_request.get("TransactionID_c"),
        }
        base_row.update({
            "complaint_type": complaint_type(
                crm_request.get("CategoryLevel2_c"), crm_request.get("CategoryLevel3_c")
            ),
            "txn_found": as_flag(db_row.get("txn_found"), 0),
            "txn_owner_ok": as_flag(db_row.get("txn_owner_ok"), 0),
            "exclusion_key": key,
            "is_excluded": 1 if key else 0,
            "exclusion_known": 1 if key in EXCLUSION_REASONS else 0,
            "goc_status": (row_get(db_row, "spin_the_wheel_attempt_status") or "").upper() or "NONE",
            "goc_source": row_get(db_row, "goc_source"),
            "has_manual_chance": as_flag(db_row.get("has_manual_chance"), 0),
            "reward_type": row_get(db_row, "reward_type"),
            "reward_amount": db_row.get("reward_amount"),
            "reward_percentage": db_row.get("reward_percentage"),
            "refund_flag": as_flag(db_row.get("refund_flag"), 0),
            "first_name": row_get(db_row, "first_name"),
            "first_name_en": row_get(db_row, "first_name_en"),
        })
        return base_row

    def get_rules(self):
        return load_static_rules(self.product_key)

    def match(self, row: dict, rules_df) -> dict:
        # Fail closed: the transaction must belong to the ticket's customer.
        if row.get("txn_found") != 1 or row.get("txn_owner_ok") != 1:
            return {"decision": "NO_MATCH", "rule_id": None, "response_en": "",
                    "response_ar": "", "ticket_action": "ESCALATE"}
        decision = match_rule(row, rules_df)
        # Exclusion replies carry the actual reason (booklet: "explain the
        # actual reason to the customer").
        if row.get("is_excluded") == 1 and row.get("exclusion_key") in EXCLUSION_REASONS:
            reason_en, reason_ar = EXCLUSION_REASONS[row["exclusion_key"]]
            for lang, reason in (("en", reason_en), ("ar", reason_ar)):
                key = f"response_{lang}"
                if decision.get(key):
                    decision[key] = decision[key].replace("{reason}", reason)
        return decision
