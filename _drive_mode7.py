"""Headless driver for cli.run_gen_verify() -- the real mode-7 production path
(gen -> Generated.txt -> reuse session -> attach phone -> GeneratedSMS.txt).
Phone is rented only AFTER the account exists, so an INKIRU drought costs $0.
"""
import cli
cli.run_gen_verify()
