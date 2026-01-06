from .config.settings import CFG
from .core.utils import make_logger
from .core.pipeline import StrategicPipeline
from .utils.docs import generate_data_dictionary
import sys

def main():
    logger = make_logger(CFG)
    logger.info("=" * 60)
    logger.info("Initializing Multi-Symbol Strategic Pipeline...")
    logger.info(f"Symbols: {CFG.symbols}")
    logger.info(f"Date Range: {CFG.start_date} to {CFG.end_date}")
    logger.info(f"Frequencies: {CFG.aggregation_freqs}")
    logger.info(f"Overwrite Existing: {CFG.overwrite_existing}")
    logger.info("=" * 60)
    
    try:
        for symbol in CFG.symbols:
            logger.info(f"\n{'='*20} Processing {symbol} {'='*20}")
            pipeline = StrategicPipeline(CFG, logger, symbol)
            pipeline.run()
            logger.info(f"Completed {symbol}")
        
        # Generate Data Dictionary once after all symbols
        generate_data_dictionary(CFG.output_root)
        
        logger.info("\n" + "=" * 60)
        logger.info("ALL SYMBOLS COMPLETED SUCCESSFULLY.")
        logger.info("=" * 60)
        
    except KeyboardInterrupt:
        logger.warning("Pipeline interrupted by user.")
        sys.exit(0)
    except Exception as e:
        logger.critical(f"FATAL ERROR: {e}", exc_info=True)
        sys.exit(1)

if __name__ == "__main__":
    main()
