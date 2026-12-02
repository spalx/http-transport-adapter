import { BaseError } from '@spalx/rest-pkg';

// An answer other than 200 from another service, with that answer's status and error text.
export default class TransportStatusError extends BaseError {
  private readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }

  get code(): number {
    return this.status;
  }
}
