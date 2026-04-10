use anyhow::Result;
use reqwest::Client;
use tracing::{info, error};
use crate::models::{WhaleAlert, DiscordEmbed, DiscordWebhookPayload};

pub fn emit_alert(alert: &WhaleAlert) {
    info!(
        score = alert.score,
        market = %alert.market_question,
        outcome = %alert.outcome,
        side = %alert.trade.side,
        notional = alert.features.notional_usdc,
        price = alert.trade.price,
        trader = ?alert.trade.trader_address,
        "🐋 WHALE ALERT"
    );

    println!(
        "\n╔══════════════════════════════════════════════════════╗\n\
         ║  WHALE ALERT  score={:.3}                            \n\
         ║  Market : {}\n\
         ║  Outcome: {}  Side: {}  Price: {:.4}  Notional: ${:.0}\n\
         ║  Trader : {}\n\
         ╚══════════════════════════════════════════════════════╝",
        alert.score,
        alert.market_question,
        alert.outcome,
        alert.trade.side,
        alert.trade.price,
        alert.features.notional_usdc,
        alert.trade.trader_address.as_deref().unwrap_or("unknown"),
    );
}

pub async fn emit_discord(alert: &WhaleAlert, webhook_url: &str) -> Result<()> {
    let client = Client::new();
    let description = format!(
        "**Market:** {}\n**Outcome:** {}  **Side:** {}  **Price:** {:.4}  **Notional:** ${:.0}\n**Score:** {:.3}\n**Trader:** `{}`",
        alert.market_question,
        alert.outcome,
        alert.trade.side,
        alert.trade.price,
        alert.features.notional_usdc,
        alert.score,
        alert.trade.trader_address.as_deref().unwrap_or("unknown"),
    );

    let payload = DiscordWebhookPayload {
        username: "Whale Monitor".to_string(),
        embeds: vec![DiscordEmbed {
            title: "🐋 Whale Alert".to_string(),
            description,
            color: 0x0099FF,
        }],
    };

    let response = client.post(webhook_url).json(&payload).send().await?;

    if !response.status().is_success() {
        error!(status = %response.status(), "Discord webhook delivery failed");
    }

    Ok(())
}
