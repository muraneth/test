use crate::error::Error;
use crate::log_info;
use crate::public_client::traits::*;

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::types::exchange::ExchangeType;
use crate::types::token::TokenPair;

pub struct BaseExchange<Pub, R>
where
    Pub: PublicDataClient + Send + 'static,
    R: PublicRestClient + Send + 'static,
{
    pub exchange_type: ExchangeType,

    pub public_clients: Option<Arc<Mutex<Vec<Pub>>>>,
    pub connection_count: usize,
    pub rest_client: Option<Arc<Mutex<R>>>,
    pub symbol_distribution: HashMap<usize, Vec<String>>,
}

impl<Pub, R> BaseExchange<Pub, R>
where
    Pub: PublicDataClient + Send + 'static,
    R: PublicRestClient + Send + 'static,
{
    pub async fn initialization(&mut self) -> Result<(), Error> {
        if let Some(clients) = &self.public_clients {
            let mut clients = clients.lock().await;
            for client in clients.iter_mut() {
                client.initialize().await?;
            }
        }
        Ok(())
    }

    pub async fn subscribe_market_data(&mut self, symbols: &[String]) -> Result<(), Error> {
        let connection_count = self.connection_count;
        let mut connection_symbols: Vec<Vec<String>> = vec![Vec::new(); connection_count];

        for (i, symbol) in symbols.iter().enumerate() {
            let conn_idx = i % connection_count;
            connection_symbols[conn_idx].push(symbol.clone());
            self.symbol_distribution
                .entry(conn_idx)
                .or_insert_with(Vec::new)
                .push(symbol.clone());
        }

        // Subscribe each connection to its assigned symbols
        for (i, symbols_subset) in connection_symbols.iter().enumerate() {
            // log_info!("symbols subset: {:?}", symbols_subset);
            if !symbols_subset.is_empty() {
                if let Some(clients) = &self.public_clients {
                    let mut clients = clients.lock().await;
                    let connection = &mut clients[i];

                    connection.subscribe(symbols_subset).await?;
                    // connection.subscribe_funding_rate(symbols_subset).await?;
                }
            }
        }
        log_info!("subscribed to {} symbols", symbols.len());

        Ok(())
    }

    pub async fn get_all_spot_symbols(&self) -> Result<Vec<TokenPair>, Error> {
        if let Some(client) = &self.rest_client {
            let client = client.lock().await;
            client.get_all_spot_symbols().await
        } else {
            Err(Error::ConnectionFailed(
                "Rest client not initialized".to_string(),
            ))
        }
    }

    pub async fn get_all_futures_pairs(&self) -> Result<Vec<TokenPair>, Error> {
        if let Some(client) = &self.rest_client {
            let client = client.lock().await;
            client.get_all_futures_pairs().await
        } else {
            Err(Error::ConnectionFailed(
                "Rest client not initialized".to_string(),
            ))
        }
    }
}
