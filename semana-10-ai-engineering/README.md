# Semana 10 — AI engineering: specs primero, código después

Esta semana trata de cómo trabajar con un agente de código (Cursor, Claude Code) sin perder el control del pipeline.
El método es **spec-driven**:

1. Antes de escribir código, una spec por capa que dice qué entra, qué sale, qué se valida y cómo se garantiza la
   idempotencia.
2. Reglas del proyecto (stack, convenciones) que el agente recibe en cada conversación.
3. Specs inmutables: el agente las lee pero no las "mejora" por su cuenta.
4. El agente genera DDL + ETL capa por capa y yo valido cada una contra la spec (conteos, nulls, duplicados) antes de
   pasar a la siguiente.

En esta carpeta está ese esqueleto aplicado al dataset de propiedades: las specs describen el pipeline que construí
en las semanas 3 a 9, con las decisiones y los números reales. El método aplicado de punta a punta, con código
generado y validado capa por capa, está en mi trabajo final
[pulso-economico-ar](https://github.com/nicorg96/pulso-economico-ar), que tiene su propio
[CLAUDE.md](https://github.com/nicorg96/pulso-economico-ar/blob/main/CLAUDE.md) y
[spec](https://github.com/nicorg96/pulso-economico-ar/blob/main/docs/spec.md).

```
semana-10-ai-engineering/
├── PROJECT_SPEC.md                   # visión general, reglas transversales, criterios de aceptación
├── .cursor/rules/
│   ├── stack-databricks.mdc          # stack y convenciones (paso 0.3)
│   └── specs-inmutables.mdc          # protección de las specs (paso 0.4)
├── landing/SPEC.md
├── bronze/SPEC.md
├── silver/SPEC.md
├── gold/SPEC.md
└── semantic/SPEC.md
```

## Lo que aprendí trabajando así

- **La spec es el contrato y el prompt a la vez.** "Hacé la capa Silver" da algo genérico. "Implementá
  `silver/SPEC.md`" da código que puedo verificar regla por regla.
- **El agente es rápido, pero no sabe nada de mis datos.** Si no está escrito en las reglas, tiende a proponer `INSERT INTO` (no idempotente), promedia pesos con
  dólares o usar `FLOAT` para plata. Por eso cada una de esas trampas está escrita como regla en
  `stack-databricks.mdc`.
- **Validar cada capa antes de seguir.** Un error en Silver detectado en Gold cuesta el triple. Los criterios de
  aceptación de cada spec (conteos, PK única, FKs sin huérfanos) son las mismas queries que después quedaron como
  checks de data quality en el workflow de la semana 9.
- **Las specs protegidas evitan la deriva.** Sin la regla de inmutabilidad, el agente reescribe la spec para que
  coincida con su código, y la spec deja de servir como referencia.
