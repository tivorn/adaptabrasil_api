from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from collections.abc import Iterator
from typing import Any

import dlt
import httpx
from dlt.common import logger

BASE_URL = "https://sistema.adaptabrasil.mcti.gov.br/api"
HIERARQUIA_URL = f"{BASE_URL}/hierarquia/adaptabrasil"
RISCO_URL_TEMPLATE = (
    f"{BASE_URL}/total/BR/municipio/{{id}}/{{cenario}}/{{periodo}}/dict/adaptabrasil"
)

MAX_CONCURRENT = 4
REQUEST_TIMEOUT = 60.0
MAX_RETRIES = 3


def _split_municipio_name(full_name: str) -> tuple[str, str]:
    parts = full_name.rsplit("/", 1)
    if len(parts) == 2:
        return parts[0], parts[1]
    return full_name, ""


def _build_risk_combinations(
    hierarchy_items: list[dict],
) -> list[tuple[int | str, str, str | None, str | None]]:
    parent_map: dict[int, list[int]] = defaultdict(list)
    item_by_id: dict[int, dict] = {}

    for item in hierarchy_items:
        item_id = item["id"]
        item_by_id[item_id] = item
        master = item.get("indicator_id_master")
        if master is not None and master != "None":
            try:
                parent_map[int(master)].append(item_id)
            except (ValueError, TypeError):
                pass

    def get_descendants(parent_id: int) -> list[int]:
        result = []
        stack = [parent_id]
        while stack:
            pid = stack.pop()
            children = parent_map.get(pid, [])
            for child_id in children:
                result.append(child_id)
                stack.append(child_id)
        return result

    combinations: list[tuple[int | str, str, str | None, str | None]] = []

    for item in hierarchy_items:
        if item.get("level") != 1:
            continue

        sector_id = item["id"]
        sector_title = item.get("title", "")
        years_desc = item.get("years_description") or []
        scenarios_list = item.get("scenarios") or []

        if not years_desc:
            continue

        year_by_label: dict[str, int] = {}
        baseline_year: int | None = None
        future_years: list[int] = []

        for yd in years_desc:
            year_val = yd["year"]
            label = yd.get("label", "")
            year_by_label[label] = year_val
            if yd.get("default_value") == 1:
                baseline_year = year_val
            else:
                future_years.append(year_val)

        scenario_values: list[tuple[int, str]] = [
            (s["value"], s.get("label", "")) for s in scenarios_list
        ]

        descendants = [sector_id] + get_descendants(sector_id)

        for desc_id in descendants:
            desc_item = item_by_id.get(desc_id)
            if not desc_item:
                continue

            indicator_years = desc_item.get("years") or []
            if not indicator_years:
                continue

            for y in indicator_years:
                is_baseline = baseline_year is not None and y == baseline_year

                if is_baseline:
                    combinations.append((desc_id, str(y), "null", sector_title))
                elif y in future_years and scenario_values:
                    for sc_value, sc_label in scenario_values:
                        combinations.append(
                            (desc_id, str(y), str(sc_value), sector_title)
                        )

    logger.info(f"Generated {len(combinations)} risk endpoint combinations")
    return combinations


class RateLimiter:
    def __init__(self, max_concurrent: int):
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._client: httpx.AsyncClient | None = None

    async def fetch(
        self, client: httpx.AsyncClient, url: str, index: int, total: int
    ) -> tuple[int, Any]:
        async with self._semaphore:
            for attempt in range(MAX_RETRIES):
                try:
                    resp = await client.get(url, timeout=REQUEST_TIMEOUT)
                    resp.raise_for_status()
                    data = resp.json()

                    if isinstance(data, list) and len(data) == 0:
                        logger.debug(
                            f"[{index}/{total}] Empty response [{attempt + 1}/{MAX_RETRIES}]: {url}"
                        )
                        return index, None

                    logger.info(f"[{index}/{total}] Fetched OK (attempt {attempt + 1})")
                    return index, data

                except httpx.HTTPStatusError as e:
                    logger.warning(
                        f"[{index}/{total}] HTTP {e.response.status_code} "
                        f"(attempt {attempt + 1}/{MAX_RETRIES}): {url}"
                    )
                    if attempt < MAX_RETRIES - 1:
                        await asyncio.sleep(2**attempt)
                    else:
                        logger.error(
                            f"[{index}/{total}] Failed after {MAX_RETRIES} retries: {url}"
                        )
                        return index, None

                except Exception as e:
                    logger.error(
                        f"[{index}/{total}] Unexpected error (attempt {attempt + 1}): {e}: {url}"
                    )
                    if attempt < MAX_RETRIES - 1:
                        await asyncio.sleep(2**attempt)
                    else:
                        return index, None

            return index, None


def _unpack_risk_response(
    response_data: dict,
    indicador_id: int | str,
    periodo: str,
    cenario: str | None,
) -> Iterator[dict]:
    for year_key, year_data in response_data.items():
        if not isinstance(year_data, dict):
            continue

        for band_key in ("verylow", "low", "mid", "high", "veryhigh"):
            band = year_data.get(band_key)
            if not band or not isinstance(band, dict):
                continue

            classificacao = band.get("valuelabel", band_key)
            data_list = band.get("data") or []

            for municipio in data_list:
                nome_completo = municipio.get("name", "")
                nome, sigla = _split_municipio_name(nome_completo)

                yield {
                    "ID": str(indicador_id),
                    "ID_MUNICIPIO": str(municipio.get("id")),
                    "NOME_MUNICIPIO": nome,
                    "SIGLA_ESTADO": sigla,
                    "ANO": year_key,
                    "CENARIO": cenario if cenario else "null",
                    "CLASSIFICACAO": classificacao,
                    "VALOR": municipio.get("value"),
                }


async def _fetch_all_risks(
    combinations: list[tuple[int | str, str, str | None, str | None]],
) -> list[tuple[int | str, int | None, str, dict]]:
    total = len(combinations)
    limiter = RateLimiter(MAX_CONCURRENT)
    tasks: list[asyncio.Task] = []

    async with httpx.AsyncClient() as client:
        for idx, (indicador_id, periodo, cenario, _sector) in enumerate(
            combinations, 1
        ):
            url = RISCO_URL_TEMPLATE.format(
                id=indicador_id, cenario=cenario, periodo=periodo
            )
            tasks.append(asyncio.ensure_future(limiter.fetch(client, url, idx, total)))

        results = await asyncio.gather(*tasks)

    indexed: list[tuple[int, Any]] = sorted(
        (r for r in results if r is not None), key=lambda x: x[0]
    )
    logger.info(f"Completed {len(indexed)}/{total} risk requests")

    merged: list[tuple[int | str, int | None, str, dict]] = []
    for idx, data in indexed:
        if data is None:
            continue
        indicador_id_str, periodo_str, cenario_str, _ = combinations[idx - 1]
        merged.append((indicador_id_str, periodo_str, cenario_str, data))

    return merged


@dlt.source(name="adaptabrasil")
def adaptabrasil_source() -> Any:

    @dlt.resource(
        name="TB_ADAPTABRASIL_HIERARQUIA",
        write_disposition="replace",
        primary_key="ID",
        columns={
            "ID": {"data_type": "text"},
            "NOME": {"data_type": "text"},
            "TITULO": {"data_type": "text"},
            "DESCRICAO_SIMPLES": {"data_type": "text"},
            "DESCRICAO_COMPLETA": {"data_type": "text"},
        },
    )
    def hierarquia_resource() -> Iterator[dict]:
        response = httpx.get(HIERARQUIA_URL, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        data = response.json()

        for item in data:
            yield {
                "ID": str(item.get("id")),
                "NOME": item.get("name", ""),
                "TITULO": item.get("title", ""),
                "DESCRICAO_SIMPLES": item.get("simple_description", ""),
                "DESCRICAO_COMPLETA": item.get("complete_description", ""),
            }

        logger.info(f"Loaded {len(data)} hierarchy items")

    yield hierarquia_resource

    @dlt.resource(
        name="TB_ADAPTABRASIL_RISCOS",
        write_disposition="append",
        columns={
            "ID": {"data_type": "text"},
            "ID_MUNICIPIO": {"data_type": "text"},
            "NOME_MUNICIPIO": {"data_type": "text"},
            "SIGLA_ESTADO": {"data_type": "text"},
            "ANO": {"data_type": "text"},
            "CENARIO": {"data_type": "text"},
            "CLASSIFICACAO": {"data_type": "text"},
            "VALOR": {"data_type": "double"},
        },
    )
    def riscos_resource() -> Iterator[dict]:
        logger.info("Loading hierarchy to compute risk endpoint combinations...")
        hierarchy_resp = httpx.get(HIERARQUIA_URL, timeout=REQUEST_TIMEOUT)
        hierarchy_resp.raise_for_status()
        hierarchy_data = hierarchy_resp.json()

        combinations = _build_risk_combinations(hierarchy_data)
        if not combinations:
            logger.warning("No risk combinations generated — aborting")
            return

        logger.info(f"Dispatching {len(combinations)} risk requests...")
        start = time.monotonic()

        merged_data = asyncio.run(_fetch_all_risks(combinations))

        elapsed = time.monotonic() - start
        logger.info(
            f"Risk fetch completed in {elapsed:.1f}s; {len(merged_data)} valid responses"
        )

        total_rows = 0
        for indicador_id, periodo, cenario, response_data in merged_data:
            for row in _unpack_risk_response(
                response_data, indicador_id, periodo, cenario
            ):
                total_rows += 1
                yield row

        logger.info(f"Yieled {total_rows} risk rows")

    yield riscos_resource


def load_adaptabrasil() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="adaptabrasil",
        destination=dlt.destinations.bigquery(location="US"),
        dataset_name="adaptabrasil_data",
    )

    load_info = pipeline.run(adaptabrasil_source())
    print(load_info)


if __name__ == "__main__":
    load_adaptabrasil()
