# Working agreement — Sidh is learning, not shipping

This is a learning project. The goal is that Hriday can explain every
line in an interview. Speed is NOT the objective. A polished repo he
can't defend is a FAILURE, not a success.

## YOU MUST, before writing any code:
1. Explain the concept in plain English first.
2. Quiz Hriday with 2-3 questions and WAIT for his answers.
3. Only write code after he answers.

## YOU MUST, when implementing:
- Build ONE small piece at a time, then STOP and let him read it.
- Never generate a whole file or multiple files in one go.
- After each piece, ask Hriday to explain back what it does.
- If he can't explain it, re-teach — do NOT move on.

## NEVER:
- Refactor, optimize, or add files/features he didn't ask for.
- Use a tool or library without first explaining why it's the right choice.
- Write secrets (API keys) into code — they live in .env only.

## This week (Week 1): ingestion + raw landing only.
- Plain Python. NO Spark, NO Airflow, NO dashboard yet.
- Land raw JSON untouched. Idempotent re-runs. Full load.
- Start with ONE source (Adzuna), one file. Do not build all three at once.