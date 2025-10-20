# Using Tentacle as a Git Submodule

## What is a Git Submodule?

A git submodule allows you to include one Git repository inside another. Perfect for including Tentacle in your trading project!

---

## Setup: Add Tentacle as Submodule

### Step 1: In Your Project, Add Tentacle as Submodule

```bash
cd /path/to/your-project

# Add Tentacle as a submodule in a 'lib' directory
git submodule add https://github.com/yourusername/Tentacle.git lib/tentacle

# OR if using SSH
git submodule add git@github.com:yourusername/Tentacle.git lib/tentacle

# Initialize and update
git submodule update --init --recursive
```

Your project structure will now look like:
```
your-project/
├── Cargo.toml
├── src/
│   └── main.rs
└── lib/
    └── tentacle/       # ← Tentacle submodule
        ├── src/
        ├── Cargo.toml
        └── ...
```

### Step 2: Update Your Cargo.toml

```toml
[package]
name = "my-trading-bot"
version = "0.1.0"
edition = "2021"

[dependencies]
# Reference the submodule with relative path
tentacle = { path = "lib/tentacle" }
tokio = { version = "1.28", features = ["full"] }
```

### Step 3: Use Tentacle in Your Code

```rust
use tentacle::{ExchangeType, OrderbookEvent, OrderbookStreamManager, StreamConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = StreamConfig::new()
        .with_exchanges(vec![ExchangeType::Bybit])
        .with_symbols(vec!["BTC".to_string()]);

    let (mut manager, mut receiver) = 
        OrderbookStreamManager::create_with_channel(config)?;

    tokio::spawn(async move { manager.start().await });

    while let Some(event) = receiver.recv().await {
        println!("Event: {:?}", event.symbol());
    }

    Ok(())
}
```

### Step 4: Run Your Project

```bash
cargo run
```

---

## Working with Submodules

### Clone Your Project (on another machine)

```bash
# Clone with submodules
git clone --recurse-submodules https://github.com/you/your-project.git

# OR if already cloned without submodules
git clone https://github.com/you/your-project.git
cd your-project
git submodule update --init --recursive
```

### Update Tentacle to Latest Version

```bash
cd lib/tentacle
git pull origin main
cd ../..
git add lib/tentacle
git commit -m "Updated Tentacle submodule"
```

### Pin to Specific Tentacle Version

```bash
cd lib/tentacle
git checkout v0.1.0  # Or any tag/commit
cd ../..
git add lib/tentacle
git commit -m "Pin Tentacle to v0.1.0"
```

### Check Submodule Status

```bash
git submodule status
```

---

## Advantages of Submodule

✅ **Version Control**: Pin to specific Tentacle version  
✅ **Offline Work**: Tentacle code is local  
✅ **Development**: Easy to modify Tentacle if needed  
✅ **No External Dependencies**: Don't rely on crates.io or network  
✅ **Team Consistency**: Everyone uses same Tentacle version

## Disadvantages

❌ **Extra Setup**: Team needs to run `git submodule update`  
❌ **Update Complexity**: Need to explicitly update submodule  
❌ **Two Repos**: Changes to Tentacle need separate commits

---

## Alternative: Workspace (Even Better!)

If you control both projects, consider using Cargo workspace:

```
workspace/
├── Cargo.toml          # Workspace root
├── tentacle/           # Tentacle library
│   ├── Cargo.toml
│   └── src/
└── my-bot/            # Your trading bot
    ├── Cargo.toml
    └── src/
```

**Workspace `Cargo.toml`:**
```toml
[workspace]
members = [
    "tentacle",
    "my-bot",
]
```

**Your bot's `Cargo.toml`:**
```toml
[dependencies]
tentacle = { path = "../tentacle" }
```

**Benefits:**
- Single `cargo build` for everything
- Shared `target/` directory
- Easier development workflow

---

## Quick Start Script

Save this as `setup.sh` in your project:

```bash
#!/bin/bash

# Setup Tentacle as submodule
if [ ! -d "lib/tentacle" ]; then
    echo "Adding Tentacle submodule..."
    git submodule add https://github.com/yourusername/Tentacle.git lib/tentacle
    git submodule update --init --recursive
    echo "Tentacle added!"
else
    echo "Tentacle already exists, updating..."
    git submodule update --remote lib/tentacle
    echo "Tentacle updated!"
fi

echo "Building project..."
cargo build

echo "✓ Ready to use Tentacle!"
```

Run: `chmod +x setup.sh && ./setup.sh`

---

## Summary

**Yes, you can use git submodule!** It's a good choice for:
- Enterprise projects
- Teams that want version control
- Projects that might modify Tentacle

**Quick commands:**
```bash
# Add submodule
git submodule add https://github.com/yourusername/Tentacle.git lib/tentacle

# In Cargo.toml
tentacle = { path = "lib/tentacle" }

# Clone project with submodule
git clone --recurse-submodules <your-repo>
```

That's it! 🎉

