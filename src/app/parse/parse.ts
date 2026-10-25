import { ChangeDetectorRef, Component, inject } from '@angular/core';
import { ActivatedRoute, RouterLink, RouterOutlet } from '@angular/router';
import { FormControl, FormGroup, ReactiveFormsModule } from '@angular/forms';
import { AllocatingService } from '../allocating.service';
import { Allocation } from '../allocation';

@Component({
  imports: [RouterLink, RouterOutlet, ReactiveFormsModule],
  selector: 'app-parse',
  styleUrl: './parse.scss',
  templateUrl: './parse.html',
})
export class Parse {
  route: ActivatedRoute = inject(ActivatedRoute);
  allocatingService: AllocatingService = inject(AllocatingService);
  changeDetectorRef: ChangeDetectorRef = inject(ChangeDetectorRef);
  allocation: Allocation | undefined;
  manualForm = new FormGroup({
    emails: new FormControl(''),
  });
  constructor() {
    const number = parseInt(this.route.snapshot.params['id']);
    this.allocatingService.getAllocationById(number).then((allocation) => {
      this.allocation = allocation;
      this.changeDetectorRef.markForCheck();
    });
  }

  submitManualAddresses() {
    this.allocatingService.submitEmailAddresses(
      this.manualForm.value.emails ?? '',
    );
  }
}
