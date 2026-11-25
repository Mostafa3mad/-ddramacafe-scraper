#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
DramaCafe Ultimate Extractor Pro - Launcher
Developer: Mostafa Emad
"""
import sys
import os

if __name__ == "__main__":
    from final_scraper import main_menu, parse_arguments, run_bulk_scraping_live, scrape_full_sitemap
    args = parse_arguments()
    if args.sitemap:
        scrape_full_sitemap(workers=args.workers)
    elif args.resume:
        run_bulk_scraping_live(args.workers, args.embed_workers, resume_only=True)
    elif args.full:
        run_bulk_scraping_live(args.workers, args.embed_workers, resume_only=False)
    else:
        main_menu(series_workers=args.workers, embed_workers=args.embed_workers)
