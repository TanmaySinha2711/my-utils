using Konscious.Security.Cryptography;
using System.Security.Cryptography;
using System.Text;

namespace Utils.EncryptionUtil;

public static class EncryptionUtil
{
    private const int _saltSize = 16;
    private const int _keySize = 32;
    private const int _encryptionVersion = 1;

    public static string Encrypt(string plaintext, string password)
    {
        if (string.IsNullOrEmpty(plaintext))
        {
            throw new ArgumentNullException(nameof(plaintext));
        }

        if (string.IsNullOrEmpty(password))
        {
            throw new ArgumentNullException(nameof(password));
        }

        try
        {
            // Generate a new random salt
            var salt = new byte[_saltSize];
            using (var rng = RandomNumberGenerator.Create())
            {
                rng.GetBytes(salt);
            }

            // Derive the key using the password and salt
            var key = DeriveKeyFromSalt(password, salt);

            using var aes = Aes.Create();
            aes.Key = key;
            aes.GenerateIV();
            aes.Mode = CipherMode.CBC;
            aes.Padding = PaddingMode.PKCS7;

            using var ms = new MemoryStream();
            // Write version byte for future compatibility
            ms.WriteByte(_encryptionVersion);
            // Write salt
            ms.Write(salt, 0, salt.Length);
            // Write IV
            ms.Write(aes.IV, 0, aes.IV.Length);

            // Encrypt the data
            using (var encryptor = aes.CreateEncryptor())
            using (var cryptoStream = new CryptoStream(ms, encryptor, CryptoStreamMode.Write))
            {
                var plainBytes = Encoding.UTF8.GetBytes(plaintext);
                cryptoStream.Write(plainBytes, 0, plainBytes.Length);
            }

            return Convert.ToBase64String(ms.ToArray());
        }
        catch (Exception ex)
        {
            throw new EncryptionException("Encryption failed", ex);
        }
    }

    public static string Decrypt(string encryptedData, string password)
    {
        if (string.IsNullOrEmpty(encryptedData))
        {
            throw new ArgumentNullException(nameof(encryptedData));
        }

        if (string.IsNullOrEmpty(password))
        {
            throw new ArgumentNullException(nameof(password));
        }

        try
        {
            var cipherData = Convert.FromBase64String(encryptedData);
            using var ms = new MemoryStream(cipherData);

            // Read version
            var version = ms.ReadByte();
            if (version != _encryptionVersion)
            {
                throw new EncryptionException("Unsupported version");
            }

            // Read the salt that was used during encryption
            var salt = new byte[_saltSize];
            if (ms.Read(salt, 0, salt.Length) != _saltSize)
            {
                throw new EncryptionException("Invalid data format");
            }

            // Read the IV that was used during encryption
            var iv = new byte[16];
            if (ms.Read(iv, 0, iv.Length) != 16)
            {
                throw new EncryptionException("Invalid data format");
            }

            // Derive the key using the original salt
            var key = DeriveKeyFromSalt(password, salt);

            using var aes = Aes.Create();
            aes.Key = key;
            aes.IV = iv;
            aes.Mode = CipherMode.CBC;
            aes.Padding = PaddingMode.PKCS7;

            using var decryptor = aes.CreateDecryptor();
            using var cryptoStream = new CryptoStream(ms, decryptor, CryptoStreamMode.Read);
            using var resultStream = new MemoryStream();

            cryptoStream.CopyTo(resultStream);
            return Encoding.UTF8.GetString(resultStream.ToArray());
        }
        catch (Exception ex) when (ex is not EncryptionException)
        {
            throw new EncryptionException("Decryption failed", ex);
        }
    }

    public static string GenerateRandomPassword(int length, string prefix = "", bool includeSpecialSymbols = false)
    {
        const string alphanumericChars = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
        const string specialChars = "!@#$%^&*()_-+=<>?";

        if (length <= prefix.Length)
        {
            return prefix[..length];
        }

        var randomPartLength = length - prefix.Length;
        var chars = alphanumericChars + (includeSpecialSymbols ? specialChars : "");

        var result = new StringBuilder(length);
        result.Append(prefix);

        var randomBytes = new byte[randomPartLength];
        RandomNumberGenerator.Fill(randomBytes);

        for (var i = 0; i < randomPartLength; i++)
        {
            result.Append(chars[randomBytes[i] % chars.Length]);
        }

        return result.ToString();
    }

    private static byte[] DeriveKeyFromSalt(string password, byte[] salt)
    {
        using var argon2 = new Argon2id(Encoding.UTF8.GetBytes(password));
        argon2.Salt = salt;
        argon2.DegreeOfParallelism = 4;
        argon2.MemorySize = 65536;
        argon2.Iterations = 4;
        return argon2.GetBytes(_keySize);
    }
}