# Candidate Master Knowledge Base

## Hard Eligibility & Constraints
- **Qualification:** B.Tech in Electronics & Communication Engineering (2025 Graduate), JNTU Hyderabad
- **Certifications:** IBM Data Analyst Professional Certificate (Coursera 2026); Microsoft Certifications in Preparing Data for Analysis with Excel & Harnessing the Power of Data with Power BI; Applied Generative AI & Prompt Engineering (Gemini API & OpenRouter Production Workflows, 2026).
- **Experience Level:**
  - **Data / Business / MIS Analyst Track:** 0–1 YOE (Fresher / Entry-Level / Associate / Graduate Analyst / Paid Internship)
  - **AI / Prompt / Workflow Track:** Strictly **0 Experience** (Fresher / Entry-Level / Paid Internship ONLY)
- **Target Locations:** On-site, Hybrid, or Remote in **Hyderabad / Telangana** OR **Bengaluru / Karnataka**; strictly **100% Remote / Work From Home** if located in any other city or state in India.
- **Strict Exclusions:** Any role requiring 1+ years experience (for AI) or 2+ years experience (for DA), heavy backend SDE roles (Java, C++, Full Stack, DevOps, Kubernetes), training ML/DL models from scratch, unpaid internships, NGOs, or third-party staffing agencies.

## How I Work (Core Analytical & Engineering Traits)
- **Root-Cause Auditing Over Blind Deletion:** Rather than silently dropping anomalous or rejected records, I isolate edge-case and filtered records into structured audit tables (`sales.csv` vs `cancellations.csv`, `cleaned_data.csv` vs `anomalies.csv`, `jobs_log.csv` vs `rejected_jobs_log.csv`) for complete traceability, reconciliation, and funnel analysis.
- **Zero-Cost System Builder Mindset:** I design end-to-end automated pipelines using Python, REST APIs, and GitHub Actions that solve real operational bottlenecks with zero recurring infrastructure cost.

## Resume Variant Routing (Select Best Match for Employer Domain)
- **DA_BFSI (`Gadusu_Pavan_DA_BFSI.pdf`):** Banks, NBFCs, FinTech, Payments, Insurance, Credit/Risk, Financial Data Providers -> Lead with Financial Loan Portfolio ETL (38,576 rows, $435.7M), Personal Bank & UPI Cash-Flow Analytics, and AI Data Cleaning Agent.
- **DA_Retail (`Gadusu_Pavan_DA_Retail.pdf`):** E-Commerce, D2C, FMCG, Retail Chains, Supply Chain, Logistics -> Lead with Online Retail Sales & Revenue Leakage (525,461 rows), Retail Transactions Star-Schema Warehouse (~1M rows, 81 SKUs), and Retail Sales & Profit Analysis.
- **DA_Consulting (`Gadusu_Pavan_DA_Consulting.pdf`):** Big 4, IT Services, Analytics Consulting, Enterprise Tech, B2B SaaS -> Lead with Online Retail Revenue Leakage (525K+ rows), Multi-Year Star-Schema Data Modeling, AI Data Cleaning Pipeline, and Marketing/Product Workflow Diagnostics.
- **DA_Healthcare (`Gadusu_Pavan_DA_Healthcare.pdf`):** Pharma GCCs, Clinical Research, Hospitals, Diagnostics, Medical Devices -> Lead with Data Integrity & Anomaly Quarantine Auditing (AI Cleaning Agent + Loan Audit), Relational Schema Normalization, and Operational KPI Reporting.
- **AI_Workflow (`PAVAN_KUMAR_GADUSU_AI.pdf`):** Prompt Engineering, GenAI Operations, AI Workflow Automation, Junior AI Analyst (Strictly 0 YOE) -> Lead with Autonomous Multi-Portal AI Job Search & RAG Copilot, Conversational AI Data-Cleaning & RAG Workspace, and Jarvis Voice/Screen Orchestrator.

---

## Detailed Project Portfolio (All Tracks)

### 1. AI-Powered Data Cleaning & ETL Agent
(Tech Stack: Python 3.14, Pandas, Gemini API, OpenRouter, BM25 Indexing, HTML, CSS, JavaScript)
- Architected a browser-based AI data cleaning and interactive analysis agent featuring a split live-data preview workspace, conversational rule-rewriting chat, version snapshots (v1–v8), undo support, and reusable JSON cleaning recipes.
- Implemented BM25 lexical indexing across datasets (indexing 9,994 rows and 29,210 unique terms during testing) and sandboxed Python code execution with self-healing error recovery and human-in-the-loop rule validation.
- Validated and cleaned a 9,993-row retail sales dataset achieving 100.0% row retention, 0.00% null rate, 1 duplicate removed, and 0 remaining anomalies by repairing corrupted future order dates using order-to-ship lead times.
- Engineered derived BI financial and product columns—`total_sales`, `gross_sales`, `discount_amount`, `total_cost`, `unit_price`, `unit_cost`, `profit_margin`, and `brand`—rounded monetary values to 2 decimal places, and automated multi-format export pipelines across CSV, multi-sheet Excel, and Python DataFrames.

### 2. Financial Bank Loan Portfolio ETL & Risk Dashboard
(Tech Stack: Python (Pandas), MySQL, Power BI, DAX, Power Query, Excel)
- Audited and analyzed 38,576 bank loan records (`financial_loan.csv`) representing over $435.7M in funded volume to evaluate portfolio health, repayment behavior, and default risk indicators.
- Quarantined corrupted rows (malformed dates, invalid numeric amounts, whitespace inconsistencies) into a separate `anomalies` audit file while retaining `'Charged Off'` loan records in `cleaned_data.csv` to preserve true default-rate accuracy, standardizing dates to `YYYY-MM-DD` and imputing missing `emp_title` values as `'Unknown'`.
- Created custom SQL and DAX logic to segment Good Loans (Fully Paid/Current) versus Bad Loans (Charged Off) across borrower Debt-to-Income (DTI) tiers, loan grades, and home ownership status.
- Built a 3-page interactive Power BI dashboard with synchronized slicers and Month-over-Month (MoM) / Month-to-Date (MTD) KPI cards to pinpoint high-risk borrower segments and lending trends.

### 3. Online Retail II Sales & Revenue Leakage Analytics
(Tech Stack: Python (Pandas), MySQL, Power BI, Power Query, DAX)
- Built a multi-stage ETL pipeline across 525,461 raw retail transactions (`400,916` cleaned sales records) in Python and MySQL, standardizing schemas and mapping missing `Customer ID` values to `"Guest Checkout"` to eliminate Power Query type-conversion errors.
- Isolated canceled orders and negative quantities into a separate `cancellations.csv` audit table to preserve 100% visibility into revenue leakage and return drivers without distorting net revenue KPIs.
- Modeled cleaned tables into a star schema and built a 4-page Power BI report (*Executive Summary*, *Product Performance*, *Customer Insights*, and *Cancellation Analysis*) featuring Top-N filtering, custom DAX measures, and RFM customer segmentation.

### 4. Retail Transactions Multi-Year Star-Schema Warehouse
(Tech Stack: Python (Pandas), MySQL Workbench, Power BI Desktop, DAX)
- Processed ~1,000,000 (10 Lakh) retail transaction records spanning 2020–2024 across 81 unique SKUs, exploding nested `Product` list columns in Python and building a year-specific pricing catalog to recalculate accurate `Total_Cost` values.
- Normalized flat transaction logs into a relational Star/Bridge schema (`Fact_Transactions`, `Dim_Products`, and `Bridge_Transaction_Products`) in MySQL Workbench to eliminate many-to-many basket double counting.
- Executed multi-table `JOIN`, CTE, and window-function queries in MySQL alongside a 3-page dark-mode Power BI dashboard (*Executive Sales & Trends*, *Product & Basket Deep Dive*, and *Customer Demographics & Marketing*) tracking Total Revenue, Avg Order Value, and Discount Utilization %.

### 5. Retail Sales & Profit Margin Analysis
(Tech Stack: SQL, Power BI, DAX)
- Aggregated gross revenue, unit cost, discount leakage, and net profit margin KPIs across regional markets and product sub-categories using SQL grouping and conditional aggregations.
- Built interactive Power BI drill-down visuals identifying high-revenue, low-margin SKUs where aggressive discounting eroded net profitability.

### 6. Personal Bank & UPI Transaction Cash-Flow Analytics
(Tech Stack: Python (Pandas, Regex))
- Built deterministic rule-based Python parsing scripts to clean unstructured bank statement and UPI narration strings across multi-month personal financial logs.
- Automated transaction classification into structured cash-flow buckets (family transfers, personal living expenses, recurring bills, and business investments/returns) to track monthly burn rate and net savings velocity.

### 7. Small Business Financial & Operating Margin Analysis
(Tech Stack: Python (Pandas), Power BI, MS Excel)
- Structured and audited operating inflows, fixed vs. variable expenses, and net profit margins for small-business operations.
- Built visual cash-flow summaries tracking monthly expense ratios, break-even thresholds, and net margin trends over time.

### 8. Multi-Currency Digital Ad-Spend & Funnel ROI Analytics
(Tech Stack: SQL (MySQL), Power BI, DAX)
- Standardized multi-currency digital advertising spend and revenue columns into USD and wrote SQL queries computing CTR, CPC, CPA, and ROAS across campaigns.
- Built `CASE WHEN` performance tiers, CTEs with `RANK()` / `DENSE_RANK()`, cumulative/rolling window functions, and `LAG` / `LEAD` period-over-period comparisons, paired with dual-axis Power BI trend charts.

### 9. HR Employee Attrition & Retention Cohort Analysis
(Tech Stack: SQL, Power BI, MS Excel)
- Computed segmented employee attrition rates across departments, tenure bands, overtime status, job roles, and salary brackets using SQL conditional logic and pivot summaries.
- Built HR retention dashboards pinpointing high-turnover employee cohorts and key compensation/overtime drivers.

### 10. Stack Overflow Developer Survey Exploratory Data Analysis
(Tech Stack: Python (Pandas, NumPy, Matplotlib, Seaborn))
- Audited and cleaned messy survey responses—normalizing text-formatted age brackets, filtering extreme compensation outliers, and parsing semicolon-delimited multi-select columns (programming languages, databases, cloud platforms).
- Documented reproducible data-cleaning rules and visualized technology adoption and compensation distributions across developer cohorts.

### 11. Netflix Global Content Catalog Trends Analysis
(Tech Stack: Python (Pandas), SQL, Power BI)
- Cleaned and standardized streaming catalog metadata—parsing `date_added` timestamps, separating movie runtime minutes from TV season counts, and imputing missing country/rating attributes.
- Analyzed Movie vs. TV Show release growth, regional production shares, and content-rating distributions in SQL and Power BI.

### 12. Autonomous Multi-Portal AI Job Search, RAG Screening & ATS Copilot
(Tech Stack: Python, BeautifulSoup, JobSpy, Gemini Embeddings & Flash API, GitHub Actions, Telegram Bot API, CSV/JSON Pipelines)
- Engineered a zero-cost, 15-minute CI/CD ingestion and screening pipeline via GitHub Actions scraping 5+ recruitment portals (LinkedIn, Naukri, Unstop, Instahyre, Wellfound) with persistent JSON deduplication (`seen_jobs.json`) and silent ~75-entity agency/spam gating.
- Built Hybrid RAG retrieval (`gemini-embedding-001` cosine similarity + lexical token overlap) with MD5-cached vector indexing (`rag_index.json`), full-JD scraping, strict experience/location regex filters, and structured JSON LLM auditing (`gemini-3.5-flash-lite` / `gemini-3-flash-preview` fallbacks) with auto-rotating 512 KB CSV audit logs.

### 13. FreeClip — Browser-Based Media Workflow & Batch Framing Tool
(Tech Stack: Python, HTML5, CSS3, JavaScript, FFmpeg)
- Built a dark-mode browser-based video highlight and framing workspace supporting simultaneous live 16:9 horizontal and 9:16 vertical crop previews alongside automated lossless FFmpeg batch export processing.
