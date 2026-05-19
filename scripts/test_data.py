import wfdb

# Read the numerics file
record = wfdb.rdrecord('data/3000003/3000003n')

# See what signals are available
print("Signal names:", record.sig_name)
print("Number of samples:", record.sig_len)
print("Sampling frequency:", record.fs)
print("\nFirst 5 rows of data:")
print(record.p_signal[:5])