import marimo

__generated_with = "0.23.13"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo

    return (mo,)


@app.cell
def _():
    import duckdb

    DATABASE_URL = "adaptabrasil.duckdb"
    engine = duckdb.connect(DATABASE_URL, read_only=False)
    return (engine,)


@app.cell
def _(engine, mo):
    _df = mo.sql(
        f"""
        SELECT * FROM "adaptabrasil_data"."tb_adaptabrasil_hierarquia" LIMIT 100
        """,
        engine=engine
    )
    return


@app.cell
def _():
    return


@app.cell
def _(engine, mo):
    _df = mo.sql(
        f"""
        SELECT * FROM "adaptabrasil_data"."tb_adaptabrasil_riscos"
        WHERE cenario IS NOT NULL LIMIT 10;
        """,
        engine=engine
    )
    return


if __name__ == "__main__":
    app.run()
