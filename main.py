import asyncio
from collections import Counter

import httpx
from fake_useragent import UserAgent
from loguru import logger

ua = UserAgent()

HEADERS = {
    "User-Agent": ua.random,
    "Accept": "application/json, text/plain, */*",
}

BASE_URL = "https://tradeit.gg/api/v2/inventory/data"


BASE_PARAMS = {
    "gameId": "730",
    "limit": "120",
    "sortType": "Price - low",
    "searchValue": "",
    "minFloat": "0",
    "maxFloat": "1",
    "sticker": "true",
    "showTradeLock": "true",
    "onlyTradeLock": "true",
    "colors": "",
    "showUserListing": "true",
    "stickerName": "",
    "tradeLockDays[]": "8",
    "context": "trade",
    "fresh": "true",
    "isForStore": "0",
}


def is_souvenir(item: dict) -> bool:
    tags = item.get("steamTags", [])
    name = item.get("name", "")
    return "Souvenir" in tags or "Sv" in name or "Souvenir" in name


def analyze_stickers(stickers: list, item_price: float) -> dict | None:
    if not stickers:
        return None

    total = sum(s.get("price", 0) for s in stickers) / 100

    names = [s["name"] for s in stickers]
    counts = Counter(names)
    max_count = max(counts.values())
    most_common_name = max(counts, key=lambda k: counts[k])

    one_sticker_price = next(
        (s["price"] / 100 for s in stickers if s["name"] == most_common_name),
        0,
    )

    has_4_or_5_same = max_count >= 4 and one_sticker_price > item_price / 3
    sticker_value_exceeds = total > item_price * 3

    if not (sticker_value_exceeds or has_4_or_5_same):
        return None

    return {
        "total_sticker_price": total,
        "has_4_or_5_same": has_4_or_5_same,
        "same_sticker_name": most_common_name if has_4_or_5_same else "",
        "same_sticker_count": max_count if has_4_or_5_same else 0,
    }


async def fetch_page(
    client: httpx.AsyncClient, offset: int, group_id: int | None = None
) -> dict:
    params = {**BASE_PARAMS, "offset": str(offset)}
    if group_id is not None:
        params["groupId"] = str(group_id)
        params["limit"] = "500"

    for attempt in range(3):
        r = await client.get(BASE_URL, params=params, headers=HEADERS)
        if r.status_code == 429:
            wait = 2**attempt
            logger.warning(f"429 — waiting {wait}s (attempt {attempt + 1})")
            await asyncio.sleep(wait)
            continue
        r.raise_for_status()
        return r.json()

    raise httpx.HTTPError(f"Exceeded attempts for offset={offset} groupId={group_id}")


async def fetch_group(
    client: httpx.AsyncClient,
    item: dict,
    results: list,
    sem: asyncio.Semaphore,
) -> None:
    async with sem:
        if is_souvenir(item):
            return

        group_id = item.get("groupId") or item.get("id")
        if not group_id:
            return

        try:
            group_data = await fetch_page(client, offset=0, group_id=int(group_id))
        except httpx.HTTPError as e:
            logger.error(f"Request error for groupId={group_id}: {e}")
            return

        for sub_item in group_data.get("items", []):
            if not isinstance(sub_item, dict):
                continue
            if is_souvenir(sub_item):
                continue

            item_price = sub_item.get("price", 0) / 100
            stickers = sub_item.get("stickers", [])

            result = analyze_stickers(stickers, item_price)
            if result is None:
                continue

            results.append(
                {
                    "name": sub_item["name"],
                    "item_price": item_price,
                    "total_sticker_price": result["total_sticker_price"],
                    "has_4_or_5_same": result["has_4_or_5_same"],
                    "same_sticker": f"{result['same_sticker_count']}x {result['same_sticker_name']}"
                    if result["has_4_or_5_same"]
                    else "no",
                }
            )


async def main() -> None:
    results: list = []
    offset = 0
    sem = asyncio.Semaphore(1)

    async with httpx.AsyncClient(timeout=30) as client:
        while True:
            try:
                data = await fetch_page(client, offset)
            except httpx.HTTPError as e:
                logger.error(f"Catalog error for offset={offset}: {e}")
                break

            items = data.get("items", [])
            if not items:
                logger.info("Catalog empty — finished.")
                break

            tasks = [fetch_group(client, item, results, sem) for item in items]
            await asyncio.gather(*tasks)

            offset += 120
            logger.info(f"Processed offset={offset}, found: {len(results)}")
            await asyncio.sleep(3)

    results.sort(key=lambda x: x["total_sticker_price"], reverse=True)

    with open("output.txt", "w", encoding="utf-8") as f:
        for r in results:
            f.write(
                f"{r['name']}\n"
                f"  Item price:          ${r['item_price']:.2f}\n"
                f"  Sticker sum:         ${r['total_sticker_price']:.2f}\n"
                f"  4-5 same:            {r['same_sticker']}\n"
                f"{'-' * 50}\n"
            )

    logger.info(f"Done. Found {len(results)} items → output.txt")


if __name__ == "__main__":
    asyncio.run(main())
