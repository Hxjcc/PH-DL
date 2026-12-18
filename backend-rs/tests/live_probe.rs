use std::time::Duration;

use phdl_backend::parsers::client::{SiteHttpClient, SiteHttpClientConfig};

#[tokio::test]
#[ignore = "requires live network access to pornhub.com and xhamster.com"]
async fn live_probe_pornhub_and_xhamster() {
    let cases = [
        ("pornhub", "https://www.pornhub.com/"),
        ("xhamster", "https://xhamster.com/"),
    ];
    for (site, url) in cases {
        let client = SiteHttpClient::new(
            SiteHttpClientConfig::new(site)
                .timeout(Duration::from_secs(30))
                .max_retries(1)
                .max_concurrency(2),
        )
        .expect("build SiteHttpClient");
        let response = client
            .get_text(url)
            .await
            .unwrap_or_else(|err| panic!("{site} fetch failed: {err}"));
        assert!(
            response.status.as_u16() < 500,
            "{site} returned HTTP {}",
            response.status.as_u16()
        );
        assert!(
            !response.body.trim().is_empty(),
            "{site} returned an empty body"
        );
        assert!(
            response.body.to_ascii_lowercase().contains("<html"),
            "{site} response did not look like HTML"
        );
        eprintln!(
            "{site}: HTTP {} ({} bytes, final_url={})",
            response.status.as_u16(),
            response.body.len(),
            response.final_url
        );
    }
}
