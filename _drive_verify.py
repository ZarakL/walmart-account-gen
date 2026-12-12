"""Mode 2 sweep: attach phones to accounts already in Generated.txt.

These are accounts that WERE created but whose SMS step failed. They must NOT
be re-generated (the account exists), only verified -- run_gen_verify already
removed them from emails.txt, so nothing else will pick them up.
"""
import cli
cli.run_verify()
