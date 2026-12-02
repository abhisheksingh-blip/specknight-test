# Lead scoring model (TES-1)

> **PROVISIONAL.** The weights and tier thresholds below are initial values and still need approval (open question 3).
> **Approver:** TBD.

The rules live in `config/scoring_rules.yml`. `scoring_version` is the version of that file and is currently `1.0.0`. The model is a transparent rule set, not a trained model, because the sample data has no outcome field to train against.

## Score

`lead_score = title_points + company_points + website_points + notes_points`. It is an integer from 0 to 100, and the four contributions always add up to the score exactly. Every gold row stores all four contributions, so a score can always be explained.

| Factor | Range | Rule |
|---|---|---|
| `title_points` | 0–40 | Seniority from the job title plus function fit. Seniority: C-level 30, VP 25, Director 20, Manager 14, Individual contributor 7, Unknown 0. Function fit: Sales, Marketing, IT or Operations 10; any other recognised function 4; Unknown 0. |
| `company_points` | 0–25 | Sum of points per company attribute, capped at 25. Industry: Software, Technology and SaaS 10, Financial Services 8, Healthcare 7, and so on; any other industry 2. Company size band: 201–1000 or 1001–5000 10, 51–200 8, 5000+ 8, 11–50 5, 1–10 2. Revenue band: up to 5. A missing attribute scores 0. |
| `website_points` | 0–10 | 10 for a valid company domain. A free-mail domain (gmail.com and similar) or an invalid domain scores 0. |
| `notes_points` | 0–25 | Notes signal: High 25, Medium 15, Neutral 8, Low 3, Negative 0. |

**How the job title is read:** the cleaned title is matched against the ordered regular expressions in `seniority_rules` and `function_rules`, ignoring case, and the first match wins. A blank or unrecognised title gets `Unknown`.

**How the notes signal is set:** keyword lists are checked in this order: Negative, High, Medium, Low. A keyword only counts as a whole word, ignoring case. If no keyword matches, the signal is Neutral with the reason "No intent keywords found". Blank notes give Neutral with the reason "No notes provided".
- When `notes_method=ai_query`, a model classifies each note instead.
- If the model's answer is empty or invalid, the keyword signal is used and stored with `notes_method='keyword_fallback'`.
- Each signal is computed once per `(lead_key, notes_hash, scoring_version)` and stored in `silver_lead_notes_signal`. It is never regenerated, so rebuilding gold gives the same scores (AC-8).

## Tiers

| Tier | Score |
|---|---|
| Hot | 70 and above |
| Warm | 40–69 |
| Cold | below 40 |

## Score drivers

`score_drivers` lists the factors with non-zero points, highest first. Ties are ordered title, company, notes, website. For example: `Title: VP/Sales (35); Notes: High (25); Website (10)`. If every factor is 0, it reads `No positive signals`.

## Examples

| Lead | Title | Company | Website | Notes | Score | Tier |
|---|---|---|---|---|---|---|
| CEO of a 250-person software company, $10M–$50M revenue | 30 + 4 = 34 | 10 + 10 + 5 = 25 | 10 | "Asked for pricing and a demo" (High), 25 | 94 | Hot |
| IT Manager at a 5-person consulting firm, under $1M revenue, website gmail.com | 14 + 10 = 24 | 2 (other industry) + 2 (1–10) + 1 = 5 | 0 | "Not interested" (Negative), 0 | 29 | Cold |

## Versioning policy

- Any change to `config/scoring_rules.yml` (weights, patterns, keywords or tiers) must bump `scoring_version` using semver: patch for keyword or pattern fixes, minor for weight changes, major for a new factor or a new range.
- The validator in `src/lead_scoring/config.py` rejects the file, and stops the run, if:
  - a top-level key is unknown or missing;
  - the factor maximums do not add up to 100;
  - the tiers overlap;
  - a regex is invalid;
  - a notes signal is unknown.
- Every gold row records `scoring_version` and `scored_at`.
- **Rollback:** revert the file to the previous version and rerun the job. The notes signals stored for that version are reused, so no AI calls are made again.
