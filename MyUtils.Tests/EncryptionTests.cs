using NUnit.Framework;
using Utils.EncryptionUtil;

namespace MyUtils.Tests;

[TestFixture]
public class EncryptionTests
{
    [Test]
    public void Encrypt_Decrypt_ShouldReturnOriginalText()
    {
        // Arrange
        const string plaintext = "Hello, World!";
        const string password = "securepassword";

        // Act
        var encryptedText = EncryptionUtil.Encrypt(plaintext, password);
        var decryptedText = EncryptionUtil.Decrypt(encryptedText, password);

        // Assert
        Assert.That(decryptedText, Is.EqualTo(plaintext));
    }

    [Test]
    public void Encrypt_NullPlaintext_ShouldThrowArgumentNullException()
    {
        // Arrange
        string plaintext = null;
        const string password = "securepassword";

        // Act & Assert
        Assert.That(() => EncryptionUtil.Encrypt(plaintext, password), Throws.ArgumentNullException);
    }

    [Test]
    public void Encrypt_NullPassword_ShouldThrowArgumentNullException()
    {
        // Arrange
        const string plaintext = "Hello, World!";
        string password = null;

        // Act & Assert
        Assert.That(() => EncryptionUtil.Encrypt(plaintext, password), Throws.ArgumentNullException);
    }

    [Test]
    public void Decrypt_NullEncryptedData_ShouldThrowArgumentNullException()
    {
        // Arrange
        string encryptedData = null;
        const string password = "securepassword";

        // Act & Assert
        Assert.That(() => EncryptionUtil.Decrypt(encryptedData, password), Throws.ArgumentNullException);
    }

    [Test]
    public void Decrypt_NullPassword_ShouldThrowArgumentNullException()
    {
        // Arrange
        const string encryptedData = "someencrypteddata";
        string password = null;

        // Act & Assert
        Assert.That(() => EncryptionUtil.Decrypt(encryptedData, password), Throws.ArgumentNullException);
    }

    [Test]
    public void Decrypt_InvalidEncryptedData_ShouldThrowEncryptionException()
    {
        // Arrange
        const string encryptedData = "invaliddata";
        const string password = "securepassword";

        // Act & Assert
        Assert.That(() => EncryptionUtil.Decrypt(encryptedData, password), Throws.TypeOf<EncryptionException>());
    }
}

