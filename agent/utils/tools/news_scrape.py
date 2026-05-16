from newspaper import Article, build
from langchain.tools import tool


@tool
def news_scrapper(url: str, max_articles: int = 5) -> dict:
    """
    Scrapes a single news article OR multiple articles from a news site.

    - If URL is an article → returns one item
    - If URL is a news homepage → returns multiple articles (limited)

    Args:
        url (str): Article URL or news site URL
        max_articles (int): Max number of articles to scrape (default: 5)
    """

    results = []

    try:
        # Try to treat as a news source (multiple articles)
        source = build(url, memoize_articles=False)

        articles = source.articles[:max_articles]

        # If no articles found, fallback to single article
        if not articles:
            raise Exception("No articles found, fallback to single article")

        for art in articles:
            try:
                art.download()
                art.parse()
                art.nlp()

                if not art.text or len(art.text) < 200:
                    continue  # skip weak content

                results.append({
                    "url": art.url,
                    "title": art.title,
                    "text": art.text,
                    "summary": art.summary,
                    "keywords": art.keywords,
                    "authors": art.authors,
                    "publish_date": str(art.publish_date)
                })

            except Exception:
                continue  # skip failed articles

        return {
            "type": "multiple",
            "count": len(results),
            "articles": results
        }

    except Exception:
        # Fallback → single article
        try:
            article = Article(url)
            article.download()
            article.parse()
            article.nlp()

            return {
                "type": "single",
                "count": 1,
                "articles": [{
                    "url": url,
                    "title": article.title,
                    "text": article.text,
                    "summary": article.summary,
                    "keywords": article.keywords,
                    "authors": article.authors,
                    "publish_date": str(article.publish_date)
                }]
            }

        except Exception as e:
            return {
                "type": "error",
                "url": url,
                "error": str(e)
            }
