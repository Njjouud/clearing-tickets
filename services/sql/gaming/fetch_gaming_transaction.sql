-- Rewards & Loyalty (Gaming Operation / Spin the Wheel): one ticket's
-- transaction. Based on the Gaming Operation Metabase query.
--
-- @TransactionID_c     the transaction the customer selected (escaped by GamingEngine)
-- @BaraqInternalID_c   the ticket owner's User ID (escaped by GamingEngine)
--
-- Every lookup is filtered to this one transaction id, so StarRocks reads
-- only the matching rows. Where a table can hold several rows for a
-- transaction (attempts, rewards, card events, ledger legs), the latest /
-- main one is taken so the query returns a single row.
--
-- NOTE: orderbook_db__orderbook, loyalty_service_db__mada_rush_reward and
-- moneythor_service_db__fpm_* are unqualified, exactly as in the Metabase
-- query, so they must exist in the default database of the connection.

WITH ticket_base AS (
    SELECT
          '@TransactionID_c'   AS transaction_id
        , '@BaraqInternalID_c' AS baraq_internal_id
),

-- Latest Spin the Wheel attempt for the transaction (any source:
-- 1 = Transaction, 4 = Manual compensation).
goc_attempt_latest AS (
    SELECT *
    FROM (
        SELECT
              ga.original_txn_id
            , ga.user_id
            , ga.status
            , ga.goc_source
            , ga.original_txn_type
            , ga.created_at
            , ga.expiry_days
            , ga.reversal_date
            , ROW_NUMBER() OVER (
                PARTITION BY ga.original_txn_id
                ORDER BY ga.created_at DESC, ga.id DESC
              ) AS rn
        FROM polaris.`base.loyalty_service_db`.goc_attempt ga
        WHERE ga.original_txn_id = '@TransactionID_c'
    ) x
    WHERE rn = 1
),

goc_attempt_sources AS (
    SELECT
          ga.original_txn_id
        , MAX(CASE WHEN ga.goc_source = 1 THEN 1 ELSE 0 END) AS has_transaction_chance
        , MAX(CASE WHEN ga.goc_source = 4 THEN 1 ELSE 0 END) AS has_manual_chance
        , COUNT(*)                                            AS goc_attempts
    FROM polaris.`base.loyalty_service_db`.goc_attempt ga
    WHERE ga.original_txn_id = '@TransactionID_c'
    GROUP BY ga.original_txn_id
),

goc_reward_latest AS (
    SELECT *
    FROM (
        SELECT
              gr.original_txn_id
            , gr.user_id
            , gr.reward_credit_txn_id
            , gr.reward_type
            , gr.reward_percentage
            , gr.reward_amount
            , gr.reverted
            , ROW_NUMBER() OVER (
                PARTITION BY gr.original_txn_id
                ORDER BY gr.created_at DESC, gr.id DESC
              ) AS rn
        FROM polaris.`base.loyalty_service_db`.goc_reward gr
        WHERE gr.original_txn_id = '@TransactionID_c'
    ) x
    WHERE rn = 1
),

orderbook_latest AS (
    SELECT *
    FROM (
        SELECT
              o.txn_id
            , o.user_id
            , o.global_txn_status
            , o.txn_type
            , ROW_NUMBER() OVER (
                PARTITION BY o.txn_id
                ORDER BY o.updated_at DESC, o.auto_id DESC
              ) AS rn
        FROM orderbook_db__orderbook o
        WHERE o.txn_id = '@TransactionID_c'
    ) x
    WHERE rn = 1
),

spin_the_wheel_data AS (
    SELECT
          td.transaction_id AS original_txn_id
        , o.global_txn_status AS txn_status
        , COALESCE(ga.original_txn_type, o.txn_type) AS txn_type
        , gr.reward_credit_txn_id
        , gr.reward_type
        , gr.reward_percentage
        , gr.reward_amount
        , ga.status AS spin_the_wheel_attempt_status
    FROM ticket_base td
    LEFT JOIN goc_attempt_latest ga ON td.transaction_id = ga.original_txn_id
    LEFT JOIN goc_reward_latest gr  ON td.transaction_id = gr.original_txn_id
    LEFT JOIN orderbook_latest o    ON td.transaction_id = o.txn_id
),

rush_data AS (
    SELECT *
    FROM (
        SELECT
              mrr.original_txn_id
            , mrr.user_id
            , mrr.original_txn_status AS txn_status
            , mrr.original_txn_type AS txn_type
            , mrr.id AS reward_credit_txn_id
            , mrr.reward_type
            , mrr.reward_percentage
            , mrr.reward_amount
            , mrr.reward_cap
            , ROW_NUMBER() OVER (
                PARTITION BY mrr.original_txn_id
                ORDER BY mrr.created_at DESC
              ) AS rn
        FROM loyalty_service_db__mada_rush_reward mrr
        WHERE mrr.original_txn_id = '@TransactionID_c'
    ) x
    WHERE rn = 1
),

-- First P2P transfer of >= 5 SAR between the same sender and receiver.
-- (Needs the pair's full history, so the pair is found from this
-- transaction first.)
p2p_pair AS (
    SELECT ppt.sender_account_no, ppt.receiver_account_no
    FROM polaris.`base.p2p_db`.p2p_transactions ppt
    WHERE ppt.id = '@TransactionID_c'
),
p2p_base AS (
    SELECT
          ppt.id AS transaction_id
        , ROW_NUMBER() OVER (
            PARTITION BY ppt.sender_account_no, ppt.receiver_account_no
            ORDER BY ppt.created_at
          ) AS rnk
    FROM polaris.`base.p2p_db`.p2p_transactions ppt
    INNER JOIN p2p_pair pp
        ON ppt.sender_account_no = pp.sender_account_no
       AND ppt.receiver_account_no = pp.receiver_account_no
    WHERE ppt.txn_amount >= 5
      AND ppt.txn_status = 'SUCCES'
),
p2p_data AS (
    SELECT transaction_id
    FROM p2p_base
    WHERE rnk = 1
      AND transaction_id = '@TransactionID_c'
),

card_data AS (
    SELECT *
    FROM (
        SELECT
              ct2.transaction_id
            , ct2.merchant_category_code AS mcc
            , ct2.scheme AS card_type
            , ct2.transaction_classification
            , ct2.amount
            , ROW_NUMBER() OVER (
                PARTITION BY ct2.transaction_id
                ORDER BY ct2.created_date DESC, ct2.id DESC
              ) AS rn
        FROM polaris.`base.card_hub_app_db`.card_transaction ct2
        WHERE ct2.transaction_id = '@TransactionID_c'
    ) x
    WHERE rn = 1
),
-- Card transaction under the 5 SAR minimum.
card_transaction AS (
    SELECT transaction_id
    FROM card_data
    WHERE amount < 5
),

card_auth_data AS (
    SELECT
          at.transaction_id
        , MAX(at.card_product_id) AS card_product_id
    FROM polaris.`base.card_hub_payment_engine_db`.authorization_transaction at
    WHERE at.transaction_id = '@TransactionID_c'
    GROUP BY at.transaction_id
),

-- Main wallet ledger leg of the transaction (largest amount).
wallet_ledger AS (
    SELECT *
    FROM (
        SELECT
              cwl.txn_category_txn_id
            , cwl.txn_amount
            , cwl.txn_category
            , cwl.wallet_txn_status
            , cwl.created_at
            , ROW_NUMBER() OVER (
                PARTITION BY cwl.txn_category_txn_id
                ORDER BY ABS(cwl.txn_amount) DESC, cwl.created_at DESC
              ) AS rn
        FROM polaris.`base.core_wallet_db`.customer_wallet_ledger cwl
        WHERE cwl.txn_category_txn_id = '@TransactionID_c'
    ) x
    WHERE rn = 1
),

refund_txns AS (
    SELECT MAX(1) AS refund_flag
    FROM polaris.`base.core_wallet_db`.customer_wallet_ledger cwl3
    WHERE cwl3.parent_id IS NOT NULL
      AND (cwl3.txn_category_txn_id = '@TransactionID_c'
           OR cwl3.parent_id = '@TransactionID_c')
),

-- First Musaned (STFSAL) transfer of >= 500 SAR in its month for the cif.
musaned_tx AS (
    SELECT dt.cif, dt.created_at
    FROM polaris.`base.household_db`.dls_transactions dt
    WHERE dt.wallet_txn_id = '@TransactionID_c'
),
musaned_base AS (
    SELECT
          dt.wallet_txn_id AS transaction_id
        , ROW_NUMBER() OVER (
            PARTITION BY dt.cif, CONCAT(MONTH(dt.created_at), '_', YEAR(dt.created_at))
            ORDER BY dt.created_at
          ) AS rnk
    FROM polaris.`base.household_db`.dls_transactions dt
    INNER JOIN musaned_tx mt
        ON dt.cif = mt.cif
       AND MONTH(dt.created_at) = MONTH(mt.created_at)
       AND YEAR(dt.created_at) = YEAR(mt.created_at)
    WHERE dt.txn_status = 'SUCCES'
      AND dt.txn_amount >= 500
),
musanded_data AS (
    SELECT transaction_id
    FROM musaned_base
    WHERE rnk = 1
      AND transaction_id = '@TransactionID_c'
),

fpm_tip_data AS (
    SELECT
          get_json_object(ft.RAWDATA, '$.meta.transaction_details.transaction_id') AS transaction_id
        , ft.ID AS tip_id
    FROM moneythor_service_db__fpm_tip ft
    WHERE ft.TITLE = 'Game of chance attribution'
      AND get_json_object(ft.RAWDATA, '$.meta.transaction_details.transaction_id') = '@TransactionID_c'
),
fpm_customer_tip_data AS (
    SELECT
          ftd.transaction_id
        , MAX(ftd.tip_id)     AS tip_id
        , MAX(fcte.ID)        AS customer_tip_event_id
        , MAX(fcte.VALUE)     AS customer_tip_event_status
    FROM fpm_tip_data ftd
    LEFT JOIN moneythor_service_db__fpm_customer_tip fct
        ON ftd.tip_id = fct.TIP_ID
    LEFT JOIN moneythor_service_db__fpm_customer_tip_event fcte
        ON fct.ID = fcte.CUSTOMER_TIP_ID
    GROUP BY ftd.transaction_id
)

SELECT
      td.baraq_internal_id
    , td.transaction_id
    , COALESCE(stwd.reward_credit_txn_id, rd.reward_credit_txn_id) AS reward_credit_txn_id
    , COALESCE(stwd.txn_status, rd.txn_status) AS txn_status
    , cwl.txn_amount
    , COALESCE(stwd.reward_amount, rd.reward_amount) AS reward_amount
    , COALESCE(stwd.txn_type, rd.txn_type) AS txn_type
    , COALESCE(stwd.reward_type, rd.reward_type) AS reward_type
    , COALESCE(stwd.reward_percentage, rd.reward_percentage) AS reward_percentage
    , ct.mcc
    , ct.card_type
    , ct.transaction_classification
    , rd.reward_cap
    -- Eligibility: unchanged from the Gaming Operation Metabase query.
    , CASE
        WHEN ct.mcc IN (6010, 6011) AND ct.card_type = 'VISA'
            THEN 'Financial Institutions - ATM payment not eligible for spin the wheel transaction'
        WHEN ct.mcc = 6012 AND ct.card_type = 'VISA'
            THEN 'Financial Institutions - Merchandise, Services, and Debt Repayment not eligible for spin the wheel transaction'
        WHEN ct.mcc = 6211 AND ct.card_type = 'VISA'
            THEN 'Brokers in securities, stocks, bonds, commodities, and mutual funds not eligible for spin the wheel transaction'
        WHEN ct.mcc = 6051 AND ct.card_type = 'VISA'
            THEN 'Cryptocurrency platforms not eligible for spin the wheel transaction'
        WHEN ct.mcc = 6540 AND ct.card_type = 'VISA'
            THEN 'Digital Wallets & Banks not eligible for spin the wheel transaction'
        WHEN ct.mcc = 8931 AND ct.card_type = 'VISA'
            THEN 'Buy Now Pay Later (BNPL) not eligible for spin the wheel transaction'
        WHEN ct.mcc = 8999 AND ct.card_type = 'VISA'
            THEN 'Ta3meed not eligible for spin the wheel transaction'
        WHEN ct.mcc = 6513 AND ct.card_type = 'VISA'
            THEN 'STAKE KSA not eligible for spin the wheel transaction'
        WHEN ct.mcc = 6540 AND ct.card_type = 'VISA'
            THEN 'AWAED CO. not eligible for spin the wheel transaction'
        WHEN ct.mcc = 4814 AND ct.card_type = 'VISA'
            THEN 'MY STC not eligible for spin the wheel transaction'
        WHEN ct.mcc = 4121
            THEN 'Taxicabs and Limousines not eligible for spin the wheel transaction'
        WHEN ct.mcc = 4124
            THEN 'Local Passenger Transport not eligible for spin the wheel transaction'
        WHEN ct.card_type = 'MADA'
            THEN 'MADA transactions not eligible'
        WHEN crdtxn.transaction_id IS NOT NULL AND cwl.txn_category = 'CARDHUB'
            THEN 'Card Transaction Minimum Cap not meet of 5 SAR'
        WHEN cwl.txn_category = 'CASHIN'
            THEN 'Cashin not eligible for spin the wheel transaction'
        WHEN pd.transaction_id IS NULL AND cwl.txn_category = 'P2P'
            THEN 'P2P Transaction is Not eligible for Spin the Wheel'
        WHEN (
                cwl.txn_amount < 500
                AND cwl.txn_category = 'REMITA'
                AND cwl.created_at <= '2025-05-07'
             )
          OR (
                cwl.txn_amount < 1000
                AND cwl.txn_category = 'REMITA'
                AND cwl.created_at > '2025-05-07'
             )
            THEN 'Remittance Transaction Not Eligible'
        WHEN cwl.txn_amount < 25 AND cwl.txn_category = 'MKTPLC'
            THEN 'Marketplace Transaction Not Eligible'
        WHEN md.transaction_id IS NULL AND cwl.txn_category = 'STFSAL'
            THEN 'Musaned Transaction Minimum Cap not meet of either 500 SAR and/or first time in the transacted month'
        WHEN rd.reward_credit_txn_id IS NULL AND ct.card_type = 'MADA'
            THEN 'MADA rush not eligible'
      END AS eligiblity
    , cwl.txn_category
    , cwl.wallet_txn_status
    , COALESCE(rt.refund_flag, 0) AS refund_flag
    , fctd.tip_id
    , fctd.customer_tip_event_id
    , fctd.customer_tip_event_status
    , stwd.spin_the_wheel_attempt_status
    , gal.goc_source
    , gal.created_at AS goc_created_at
    , gal.reversal_date AS goc_reversal_date
    , COALESCE(gas.has_transaction_chance, 0) AS has_transaction_chance
    , COALESCE(gas.has_manual_chance, 0)      AS has_manual_chance
    , COALESCE(gas.goc_attempts, 0)           AS goc_attempts
    , cad.card_product_id
    -- Ownership: who the transaction belongs to, from any record that has it.
    , COALESCE(ob.user_id, gal.user_id, grl.user_id, rd.user_id) AS txn_user_id
    , CASE
        WHEN COALESCE(ob.user_id, gal.user_id, grl.user_id, rd.user_id) = td.baraq_internal_id THEN 1
        ELSE 0
      END AS txn_owner_ok
    , CASE
        WHEN cwl.txn_category_txn_id IS NOT NULL OR ct.transaction_id IS NOT NULL
          OR ob.txn_id IS NOT NULL OR gal.original_txn_id IS NOT NULL
        THEN 1 ELSE 0
      END AS txn_found
FROM ticket_base td
LEFT JOIN spin_the_wheel_data stwd    ON td.transaction_id = stwd.original_txn_id
LEFT JOIN rush_data rd                ON td.transaction_id = rd.original_txn_id
LEFT JOIN card_data ct                ON td.transaction_id = ct.transaction_id
LEFT JOIN wallet_ledger cwl           ON td.transaction_id = cwl.txn_category_txn_id
LEFT JOIN p2p_data pd                 ON td.transaction_id = pd.transaction_id
LEFT JOIN refund_txns rt              ON 1 = 1
LEFT JOIN card_transaction crdtxn     ON td.transaction_id = crdtxn.transaction_id
LEFT JOIN musanded_data md            ON td.transaction_id = md.transaction_id
LEFT JOIN fpm_customer_tip_data fctd  ON td.transaction_id = fctd.transaction_id
LEFT JOIN card_auth_data cad          ON td.transaction_id = cad.transaction_id
LEFT JOIN goc_attempt_latest gal      ON td.transaction_id = gal.original_txn_id
LEFT JOIN goc_attempt_sources gas     ON td.transaction_id = gas.original_txn_id
LEFT JOIN goc_reward_latest grl       ON td.transaction_id = grl.original_txn_id
LEFT JOIN orderbook_latest ob         ON td.transaction_id = ob.txn_id;
