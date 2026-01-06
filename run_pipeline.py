import sys
from pathlib import Path

# Add current directory to path so we can resolve the package
sys.path.append(str(Path(__file__).parent))

from trade_aggregator.main import main
from trade_aggregator.config.settings import CFG
from trade_aggregator.core.diagnostics import DataDiagnostics

if __name__ == "__main__":
    # 1. Run Main Pipeline (handles all symbols internally)
    main()
    
    # 2. Run Post-Processing (Diagnostics per symbol)
    print("\n=== Post-Processing: Running Diagnostics ===")
    
    for symbol in CFG.symbols:
        print(f"\n--- Diagnostics for {symbol} ---")
        diag = DataDiagnostics(CFG.output_root, symbol)
        diag.run_diagnostics()
