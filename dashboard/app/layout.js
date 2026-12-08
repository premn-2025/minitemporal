import "./globals.css";

import { SessionProvider } from "@/lib/hooks";

export const metadata = {
  title: "mini-temporal",
  description: "Live view of durable workflow runs",
};

export default function RootLayout({ children }) {
  return (
    <html lang="en">
      <body>
        <SessionProvider>{children}</SessionProvider>
      </body>
    </html>
  );
}
